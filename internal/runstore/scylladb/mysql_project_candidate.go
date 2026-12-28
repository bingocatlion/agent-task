// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/gocql/gocql"
)

const (
	mySQLStageClaimTable = "mantis_execution_mysql_stage_claim"
	mySQLStageRowsTable  = "mantis_execution_mysql_stage_rows"
	mySQLStageScope      = "offline"
)

var mySQLStageRolePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// MySQLScyllaCandidate describes the preinstalled, dedicated v23 execution
// keyspace. Catalog setup and role provisioning use the separate DBA login.
type MySQLScyllaCandidate struct {
	Administrator ConnectionConfig
	Stager        string
	Reader        string
}

type mySQLScyllaTarget struct {
	candidate              MySQLScyllaCandidate
	admin                  *gocql.Session
	runs                   *RunsRepo
	identity               string
	write                  bool
	handoff                *mySQLScyllaHandoffRoles
	returnBinding          *mySQLScyllaReturnExpectation
	restoreRecords         map[string][]byte
	restoreCatalog         *scyllaProjectRestoreCatalog
	recommission           *scyllaWorkerRecommission
	cutoverCatalog         *scyllaProjectCutoverCatalog
	allowFamilyReturnFence bool
	cutoverMaintenance     *scyllaCutoverMaintenance
	reportReverse          *MySQLScyllaReportAuthority
}

func (candidate MySQLScyllaCandidate) validate() error {
	if candidate.Administrator.Password == "" {
		return errors.New("ScyllaDB import requires provisioned DBA credentials")
	}
	return candidate.validateIdentity()
}

func (candidate MySQLScyllaCandidate) validateIdentity() error {
	cfg := candidate.Administrator
	roles := []string{cfg.Username, candidate.Stager, candidate.Reader}
	for i, role := range roles {
		if !mySQLStageRolePattern.MatchString(role) || slices.Contains(roles[:i], role) {
			return errors.New("ScyllaDB import requires distinct DBA, staging and verification roles")
		}
	}
	if cfg.Development || len(cfg.Hosts) != 1 || strings.HasPrefix(strings.ToLower(cfg.Keyspace), "system") {
		return errors.New("ScyllaDB import requires a dedicated, authenticated single-node candidate with verified TLS")
	}
	return validateKeyspace(cfg.Keyspace)
}

func IdentifyMySQLScyllaCandidate(ctx context.Context, candidate MySQLScyllaCandidate) (string, error) {
	if err := candidate.validate(); err != nil {
		return "", err
	}
	admin, err := OpenConnection(ctx, candidate.Administrator)
	if err != nil {
		return "", err
	}
	defer admin.Close()
	target := mySQLScyllaTarget{candidate: candidate, admin: admin}
	identity, err := target.checkIsolation(ctx)
	if err != nil {
		return "", err
	}
	if err := target.auditCatalog(ctx, admin); err != nil {
		return "", err
	}
	return identity, nil
}

func openMySQLScyllaTarget(ctx context.Context, candidate MySQLScyllaCandidate, identity, password string, write bool) (*mySQLScyllaTarget, error) {
	if err := candidate.validate(); err != nil {
		return nil, err
	}
	if !validMySQLHistorySHA256(identity) || password == "" {
		return nil, errors.New("ScyllaDB import requires the exact candidate digest and dedicated operation credentials")
	}
	admin, err := OpenConnection(ctx, candidate.Administrator)
	if err != nil {
		return nil, err
	}
	target := &mySQLScyllaTarget{candidate: candidate, admin: admin, identity: identity, write: write}
	if err := target.checkOffline(ctx); err != nil {
		admin.Close()
		return nil, err
	}
	config := candidate.Administrator
	config.Username, config.Password = candidate.Reader, password
	if write {
		config.Username = candidate.Stager
	}
	session, err := OpenConnection(ctx, config)
	if err != nil {
		admin.Close()
		return nil, err
	}
	target.runs = versionedRunsRepo(session, config.Keyspace, catalogMySQLProjectStageVersion)
	if err := target.auditCatalog(ctx, session); err != nil {
		target.close()
		return nil, err
	}
	return target, nil
}

func (target *mySQLScyllaTarget) close() {
	target.runs.session.Close()
	target.admin.Close()
}

func (target *mySQLScyllaTarget) auditCatalog(ctx context.Context, session *gocql.Session) error {
	audit, err := AuditCatalog(ctx, session, target.candidate.Administrator.Keyspace)
	if err != nil || audit.Version < catalogMySQLProjectStageVersion || len(audit.Attempts) != 0 {
		return errors.New("ScyllaDB import requires the complete audited v23 execution catalog")
	}
	return nil
}

func (target *mySQLScyllaTarget) checkOffline(ctx context.Context) error {
	identity, err := target.checkIsolation(ctx)
	if err != nil {
		return err
	}
	if identity != target.identity {
		return errors.New("ScyllaDB import candidate identity differs from the approved digest")
	}
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	return db.requireExecutionOffline(ctx, "MySQL project staging")
}

func (target *mySQLScyllaTarget) checkIsolation(ctx context.Context) (string, error) {
	return target.checkIsolationWithRoles(ctx, target.checkRoleInventory)
}

func (target *mySQLScyllaTarget) checkIsolationWithRoles(ctx context.Context, checkRoles func(context.Context) error) (string, error) {
	cfg := target.candidate.Administrator
	for _, setting := range []struct{ name, class string }{
		{"authenticator", "PasswordAuthenticator"}, {"authorizer", "CassandraAuthorizer"},
	} {
		var raw, value string
		err := target.admin.QueryWithContext(ctx, "SELECT value FROM system.config WHERE name=?", setting.name).Scan(&raw)
		if err != nil || json.Unmarshal([]byte(raw), &value) != nil ||
			value != setting.class && value != "org.apache.cassandra.auth."+setting.class {
			return "", errors.New("ScyllaDB import requires active password authentication and role authorization")
		}
	}
	var peer gocql.UUID
	if err := target.admin.QueryWithContext(ctx, "SELECT host_id FROM system.peers LIMIT 1").Scan(&peer); !errors.Is(err, gocql.ErrNotFound) {
		return "", errors.New("ScyllaDB import v1 requires a single-node candidate")
	}
	var host gocql.UUID
	var cluster, dc string
	query := "SELECT host_id,cluster_name,data_center FROM system.local WHERE key='local'"
	if err := target.admin.QueryWithContext(ctx, query).Consistency(gocql.One).Scan(&host, &cluster, &dc); err != nil ||
		host == (gocql.UUID{}) || cluster == "" || dc != cfg.DataCenter {
		return "", errors.New("could not identify the single-node ScyllaDB import candidate")
	}
	var replication map[string]string
	query = "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name=?"
	if err := target.admin.QueryWithContext(ctx, query, cfg.Keyspace).Scan(&replication); err != nil || replication[dc] != "1" {
		return "", errors.New("ScyllaDB import v1 requires replication factor one in its dedicated candidate data center")
	}
	if err := target.checkKeyspaceInventory(ctx); err != nil {
		return "", err
	}
	if err := checkRoles(ctx); err != nil {
		return "", err
	}
	var tables []string
	for _, name := range []string{catalogHistoryTable, mySQLStageClaimTable, mySQLRunPublicationTable} {
		var id gocql.UUID
		query := "SELECT id FROM system_schema.tables WHERE keyspace_name=? AND table_name=?"
		if err := target.admin.QueryWithContext(ctx, query, cfg.Keyspace, name).Scan(&id); err != nil || id == (gocql.UUID{}) {
			return "", errors.New("could not identify the preinstalled ScyllaDB import tables")
		}
		tables = append(tables, id.String())
	}
	identity, err := json.Marshal([]any{"scylladb-mysql-candidate-v1", host.String(), cluster, dc, cfg.Keyspace, tables,
		cfg.Username, target.candidate.Stager, target.candidate.Reader})
	if err != nil {
		return "", err
	}
	return artifactDigest(identity), nil
}

func (target *mySQLScyllaTarget) checkKeyspaceInventory(ctx context.Context) error {
	rows := target.admin.QueryWithContext(ctx, "SELECT keyspace_name FROM system_schema.keyspaces").Iter()
	var name string
	keyspace := target.candidate.Administrator.Keyspace
	for rows.Scan(&name) {
		switch name {
		case keyspace, "system", "system_auth", "system_schema", "system_distributed", "system_distributed_everywhere",
			"system_traces", "system_views", "system_virtual_schema", "system_replicated_keys", "system_cluster":
		default:
			return errors.Join(errors.New("ScyllaDB import candidate contains another application keyspace"), rows.Close())
		}
	}
	if err := rows.Close(); err != nil {
		return errors.New("could not verify the ScyllaDB import keyspace inventory")
	}
	return nil
}

func (target *mySQLScyllaTarget) checkRoleInventory(ctx context.Context) error {
	// The nested handoff identity checks run throughout v29 installation,
	// signing and verification, including before the journal exists. They
	// must use the same phase-specific inventory as the outer maintenance pass.
	if target.cutoverCatalog != nil || target.cutoverMaintenance != nil {
		scope := target.cutoverMaintenance
		if scope == nil || target.cutoverCatalog == nil {
			return errors.New("ScyllaDB runtime cutover requires its exact maintenance scope")
		}
		return target.checkCutoverMaintenanceRoles(ctx, scope.phase, scope.decisionRole, scope.writer)
	}
	if state := target.recommission; state != nil && !target.handoff.restoreInstalling {
		if state.worker != nil {
			return target.checkRecommissionRuntimeRoles(ctx, state.worker, state.nextWorkerRole)
		}
		if state.writer != nil {
			return target.checkRecommissionRoles(ctx, state.writer, state.decisionRole, state.nextWorkerRole)
		}
		return target.checkRecommissionOfflineRoles(ctx, state.nextWorkerRole)
	}
	if target.handoff != nil && target.handoff.returnAuditor != "" {
		return target.checkReturnAuditor(ctx)
	}
	candidate := target.candidate
	rows := target.admin.QueryWithContext(ctx, "LIST ROLES").Iter()
	type roleFlags struct{ super, login bool }
	roles := map[string]roleFlags{candidate.Administrator.Username: {true, true}, candidate.Stager: {false, target.handoff == nil},
		candidate.Reader: {false, true}}
	if target.handoff != nil && target.handoff.runtime != "" {
		roles[target.handoff.runtime] = roleFlags{false, !target.handoff.retiredRuntime}
	}
	runtimePresent := false
	for row := map[string]any{}; rows.MapScan(row); row = map[string]any{} {
		name, _ := row["role"].(string)
		super, validSuper := row["super"].(bool)
		login, validLogin := row["login"].(bool)
		expected, exists := roles[name]
		if target.handoff != nil && target.handoff.retiredRuntime && name == target.handoff.runtime && login {
			return errors.Join(errors.New("ScyllaDB reverse source requires the Worker login to be disabled"), rows.Close())
		}
		if !exists || !validLogin || !validSuper || super != expected.super || login != expected.login {
			return errors.Join(errors.New("ScyllaDB import candidate contains an unexpected role"), rows.Close())
		}
		delete(roles, name)
		runtimePresent = runtimePresent || target.handoff != nil && name == target.handoff.runtime
	}
	if target.handoff != nil && !target.handoff.requireRuntime {
		delete(roles, target.handoff.runtime)
	}
	if err := rows.Close(); err != nil || len(roles) != 0 {
		return errors.New("could not verify the exact ScyllaDB import role inventory")
	}
	if err := target.checkRolePermissions(ctx, candidate.Reader, true, nil); err != nil {
		return err
	}
	if target.handoff == nil {
		tables, err := target.scyllaStageTables(ctx)
		if err != nil {
			return err
		}
		if err := target.checkRolePermissions(ctx, candidate.Stager, true, tables); err != nil {
			return err
		}
	} else if err := target.checkRolePermissions(ctx, candidate.Stager, false, nil); err != nil {
		return err
	}
	if runtimePresent && target.handoff.retiredRuntime {
		if err := target.checkRolePermissions(ctx, target.handoff.runtime, false, nil); err != nil {
			return errors.Join(errors.New("ScyllaDB reverse source requires all Worker grants to be revoked"), err)
		}
	} else if runtimePresent {
		if err := target.checkRolePermissions(ctx, target.handoff.runtime, true, MySQLScyllaWorkerGrantTables()); err != nil {
			return err
		}
	}
	clients := target.admin.QueryWithContext(ctx, "SELECT username FROM system.clients").Iter()
	var username string
	for clients.Scan(&username) {
		if target.handoff != nil && target.handoff.retiredRuntime && username == target.handoff.runtime {
			return errors.Join(errors.New("ScyllaDB reverse source requires all Worker CQL clients to drain"), clients.Close())
		}
		if username != candidate.Administrator.Username && username != candidate.Reader &&
			!(target.handoff == nil && username == candidate.Stager) && !(runtimePresent && username == target.handoff.runtime) {
			return errors.Join(errors.New("ScyllaDB import candidate has an unrecognized CQL client"), clients.Close())
		}
	}
	if err := clients.Close(); err != nil {
		return errors.New("could not check the active ScyllaDB import clients")
	}
	return nil
}

func mySQLScyllaStageTables() []string {
	return []string{mySQLStageClaimTable, mySQLStageRowsTable, runCommandTable, mySQLRunAliasTable,
		mySQLRunPublicationTable, runIndexTable, runIndexBucketsTable, artifactBlobTable, artifactChunkTable}
}

func (target *mySQLScyllaTarget) scyllaStageTables(ctx context.Context) ([]string, error) {
	_, available, err := target.mysqlIssueDispatchTableID(ctx)
	if err != nil {
		return nil, err
	}
	tables := mySQLScyllaStageTables()
	if available {
		tables = append(tables, mysqlIssueDispatchImportTable)
	}
	return tables, nil
}

func (target *mySQLScyllaTarget) checkRolePermissions(ctx context.Context, role string, read bool, tables []string) error {
	cfg := target.candidate.Administrator
	// Role names have been validated before interpolation.
	subject := `"` + role + `"`
	memberships := target.admin.QueryWithContext(ctx, "LIST ROLES OF "+subject).Iter()
	for row := map[string]any{}; memberships.MapScan(row); row = map[string]any{} {
		if name, _ := row["role"].(string); name != role {
			return errors.Join(errors.New("ScyllaDB import login inherits another role"), memberships.Close())
		}
	}
	if err := memberships.Close(); err != nil {
		return errors.New("could not check the ScyllaDB import role inheritance")
	}
	rows := target.admin.QueryWithContext(ctx, "LIST ALL PERMISSIONS OF "+subject).Iter()
	wantRead := "<keyspace " + cfg.Keyspace + ">"
	writable := make(map[string]bool, len(tables))
	for _, name := range tables {
		writable["<table "+cfg.Keyspace+"."+name+">"] = true
	}
	for row := map[string]any{}; rows.MapScan(row); row = map[string]any{} {
		grantee, _ := row["role"].(string)
		resource, _ := row["resource"].(string)
		permission, _ := row["permission"].(string)
		switch {
		case read && grantee == role && permission == "SELECT" && resource == wantRead:
			read = false
		case grantee == role && permission == "MODIFY" && writable[resource]:
			delete(writable, resource)
		default:
			return errors.Join(errors.New("ScyllaDB import login has privileges outside the dedicated candidate scope"), rows.Close())
		}
	}
	if err := rows.Close(); err != nil || read || len(writable) != 0 {
		return errors.New("ScyllaDB import login is missing its exact staging or verification grants")
	}
	return nil
}

// RequireMySQLScyllaRuntimeAllowed prevents ordinary API or Worker startup on
// a candidate once an offline migration has claimed it.
func RequireMySQLScyllaRuntimeAllowed(ctx context.Context, session *gocql.Session, keyspace string) error {
	if err := validateKeyspace(keyspace); err != nil {
		return err
	}
	var intent []byte
	query := "SELECT intent FROM " + qualifiedTable(keyspace, mySQLStageClaimTable) + " WHERE scope=?"
	err := session.QueryWithContext(ctx, query, mySQLStageScope).Consistency(gocql.LocalSerial).Scan(&intent)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("could not verify ScyllaDB runtime is outside an offline MySQL import candidate: %w", err)
	}
	return errors.New("ScyllaDB execution candidate is reserved for offline MySQL import")
}
