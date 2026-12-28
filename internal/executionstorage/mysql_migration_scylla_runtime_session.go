// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net"
	"slices"
	"strings"
	"time"

	"agentflow/migrations"
	"github.com/go-sql-driver/mysql"
)

var ErrScyllaMySQLRuntimeSession = errors.New("ScyllaDB ordinary MySQL runtime session requires the exact candidate, project, account, verified TLS and role grants")

const (
	ScyllaMySQLRuntimeFirstWrite = "first-write"
	ScyllaMySQLRuntimeResume     = "post-write"
)

type ScyllaMySQLRuntimeSessionIntent struct {
	CandidateIdentitySHA256 string
	VerifiedGrantSHA256     string
	ProjectID               string
	ProcessRole             string
	AuthoritySHA256         string
	Phase                   string
}

func (i ScyllaMySQLRuntimeSessionIntent) valid() bool {
	return migrationDigestPattern.MatchString(i.CandidateIdentitySHA256) &&
		migrationDigestPattern.MatchString(i.VerifiedGrantSHA256) &&
		i.ProjectID != "" && (i.ProcessRole == "api" || i.ProcessRole == "worker")
}

// VerifyScyllaMySQLRuntimeGrantSession verifies a runtime account from the
// account's own verified TLS session and closes it. A SQL 064 receipt certifies
// its grant manifest only. Ordinary startup still requires write authority.
func VerifyScyllaMySQLRuntimeGrantSession(ctx context.Context, dsn string, caPEM []byte, i ScyllaMySQLRuntimeSessionIntent) error {
	if !i.valid() {
		return ErrScyllaMySQLRuntimeSession
	}
	config, err := newScyllaMySQLRuntimeTLSConfig(dsn, caPEM)
	if err != nil {
		return err
	}
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return ErrScyllaMySQLRuntimeSession
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	reserved, err := db.Conn(ctx)
	if err != nil {
		return ErrScyllaMySQLRuntimeSession
	}
	defer reserved.Close()
	return sanitizeMySQLReverseCandidateError(checkScyllaMySQLRuntimeGrantSession(ctx, reserved, i))
}

// ScyllaMySQLRuntimeTLSIdentity binds the authorized endpoint to the exact
// server name and trusted CA bundle used by both ordinary processes.
func ScyllaMySQLRuntimeTLSIdentity(dsn string, caPEM []byte) (string, error) {
	config, err := newScyllaMySQLRuntimeTLSConfig(dsn, caPEM)
	if err != nil {
		return "", err
	}
	return scyllaMySQLRuntimeTLSIdentity(config.TLS.ServerName, caPEM), nil
}

func scyllaMySQLRuntimeTLSIdentity(serverName string, caPEM []byte) string {
	return mysqlReverseHash(serverName + "\x00" + mysqlReverseHash(string(caPEM)))
}

// ConnectScyllaMySQLRuntime verifies the ordinary role before returning its
// pool and repeats session identity and authority checks on each new socket.
func ConnectScyllaMySQLRuntime(ctx context.Context, dsn string, caPEM []byte, i ScyllaMySQLRuntimeSessionIntent, source ScyllaMySQLReturnSource) (*sql.DB, error) {
	if source == nil || !i.valid() || !migrationDigestPattern.MatchString(i.AuthoritySHA256) ||
		(i.Phase != ScyllaMySQLRuntimeFirstWrite && i.Phase != ScyllaMySQLRuntimeResume) {
		return nil, ErrScyllaMySQLRuntimeAuthority
	}
	config, err := newScyllaMySQLRuntimeTLSConfig(dsn, caPEM)
	if err != nil {
		return nil, err
	}
	base, err := mysql.NewConnector(config)
	if err != nil {
		return nil, ErrScyllaMySQLRuntimeSession
	}
	tlsIdentity := scyllaMySQLRuntimeTLSIdentity(config.TLS.ServerName, caPEM)
	db := openScyllaMySQLRuntimePool(base, func(ctx context.Context, conn *sql.Conn) error {
		return checkScyllaMySQLRuntimeSession(ctx, conn, i, tlsIdentity, false)
	})
	reserved, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, err
	}
	err = verifyScyllaMySQLRuntimeStartup(ctx, reserved, i, tlsIdentity, source)
	reserved.Close()
	if err != nil {
		db.Close()
		return nil, sanitizeMySQLReverseCandidateError(err)
	}
	return db, nil
}

func verifyScyllaMySQLRuntimeStartup(ctx context.Context, conn *sql.Conn, i ScyllaMySQLRuntimeSessionIntent, tlsIdentity string,
	source ScyllaMySQLReturnSource,
) error {
	var authority ScyllaMySQLRuntimeAuthority
	var baseline ScyllaMySQLActivationBaseline
	found, err := readStrictMongoMySQLReverseReceipt(ctx, conn, scyllaMySQLRuntimeAuthorityTable, &authority)
	digest, hashErr := mysqlReverseReceiptSHA256(authority)
	if err != nil || !found || hashErr != nil || digest != i.AuthoritySHA256 {
		return ErrScyllaMySQLRuntimeAuthority
	}
	found, err = readStrictMongoMySQLReverseReceipt(ctx, conn, scyllaMySQLActivationBaselineTable, &baseline)
	baselineSHA, hashErr := mysqlReverseReceiptSHA256(baseline)
	if err != nil || !found || hashErr != nil || baselineSHA != authority.VerifiedBaselineSHA256 {
		return ErrScyllaMySQLRuntimeAuthority
	}
	verified := false
	err = source(ctx, func(input ScyllaMySQLReverseCandidateInput, binding string, recheck func(context.Context) error) error {
		if verified || recheck == nil || input.Proof != authority.Binding.Source || binding != authority.SourceBindingSHA256 ||
			input.NativeSnapshotSHA256 != baseline.NativeSnapshotSHA256 || mysqlReverseHash(input.OriginalServerUUID) != baseline.OriginalMySQLSHA256 {
			return ErrScyllaMySQLRuntimeAuthority
		}
		if err := checkScyllaMySQLRuntimeSession(ctx, conn, i, tlsIdentity, true); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		verified = true
		return nil
	})
	if err != nil || !verified {
		return ErrScyllaMySQLRuntimeAuthority
	}
	return nil
}

type scyllaMySQLRuntimeConnector struct {
	base  driver.Connector
	check func(context.Context, *sql.Conn) error
}

func openScyllaMySQLRuntimePool(base driver.Connector, check func(context.Context, *sql.Conn) error) *sql.DB {
	db := sql.OpenDB(scyllaMySQLRuntimeConnector{base: base, check: check})
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(30 * time.Minute)
	return db
}

func (c scyllaMySQLRuntimeConnector) Driver() driver.Driver { return c.base.Driver() }

func (c scyllaMySQLRuntimeConnector) Connect(ctx context.Context) (driver.Conn, error) {
	raw, err := c.base.Connect(ctx)
	if err != nil {
		return nil, ErrScyllaMySQLRuntimeSession
	}
	// Borrow this socket during validation. The outer pool owns its lifetime.
	probe := sql.OpenDB(scyllaMySQLRuntimeProbe{raw: raw, driver: c.Driver()})
	probe.SetMaxOpenConns(1)
	reserved, err := probe.Conn(ctx)
	if err == nil {
		err = c.check(ctx, reserved)
		reserved.Close()
	}
	probe.Close()
	if err != nil {
		raw.Close()
		return nil, sanitizeMySQLReverseCandidateError(err)
	}
	return raw, nil
}

type scyllaMySQLRuntimeProbe struct {
	raw    driver.Conn
	driver driver.Driver
}

func (p scyllaMySQLRuntimeProbe) Driver() driver.Driver { return p.driver }

func (p scyllaMySQLRuntimeProbe) Connect(context.Context) (driver.Conn, error) {
	conn, ok := p.raw.(interface {
		driver.Conn
		driver.ConnBeginTx
	})
	if !ok {
		return nil, ErrScyllaMySQLRuntimeSession
	}
	return scyllaMySQLBorrowedSession{Conn: conn, ConnBeginTx: conn}, nil
}

type scyllaMySQLBorrowedSession struct {
	driver.Conn
	driver.ConnBeginTx
}

func (scyllaMySQLBorrowedSession) Close() error { return nil }

func newScyllaMySQLRuntimeTLSConfig(dsn string, caPEM []byte) (*mysql.Config, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.Net != "tcp" || config.User == "" || config.DBName == "" ||
		config.TLSConfig != "" || config.AllowFallbackToPlaintext || config.MultiStatements || len(config.Params) != 0 {
		return nil, ErrScyllaMySQLRuntimeSession
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || host == "" {
		return nil, ErrScyllaMySQLRuntimeSession
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, ErrScyllaMySQLRuntimeSession
	}
	config.TLS = &tls.Config{ServerName: host, RootCAs: roots, MinVersion: tls.VersionTLS12}
	config.ParseTime = true
	if err := config.Apply(mysql.Charset("utf8mb4", "utf8mb4_unicode_ci")); err != nil {
		return nil, ErrScyllaMySQLRuntimeSession
	}
	return config, nil
}

func checkScyllaMySQLRuntimeGrantSession(ctx context.Context, conn *sql.Conn, i ScyllaMySQLRuntimeSessionIntent) error {
	return checkScyllaMySQLRuntimeSession(ctx, conn, i, "", false)
}

func checkScyllaMySQLRuntimeSession(ctx context.Context, conn *sql.Conn, i ScyllaMySQLRuntimeSessionIntent, tlsIdentity string, startup bool) error {
	var uuid, database, account string
	var noRoles, writable, durable bool
	if err := conn.QueryRowContext(ctx, `SELECT @@GLOBAL.server_uuid, DATABASE(), CURRENT_USER(),
		CURRENT_ROLE() = 'NONE' AND @@GLOBAL.mandatory_roles = '',
		NOT @@GLOBAL.read_only AND NOT @@GLOBAL.super_read_only,
		@@GLOBAL.event_scheduler IN ('OFF','DISABLED') AND @@GLOBAL.innodb_flush_log_at_trx_commit=1
			AND (NOT @@GLOBAL.log_bin OR @@GLOBAL.sync_binlog=1)`).Scan(&uuid, &database, &account, &noRoles, &writable, &durable); err != nil {
		return err
	}
	if !noRoles || mysqlReverseCandidateIdentity(MySQLReverseCandidate{ServerUUID: uuid, Database: database}) != i.CandidateIdentitySHA256 {
		return ErrScyllaMySQLRuntimeSession
	}
	var status, cipher string
	if err := conn.QueryRowContext(ctx, `SHOW SESSION STATUS LIKE 'Ssl_cipher'`).Scan(&status, &cipher); err != nil {
		return err
	}
	if status != "Ssl_cipher" || cipher == "" {
		return ErrScyllaMySQLRuntimeSession
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	role, grant, decision, err := readScyllaMySQLRuntimeGrantSession(ctx, tx, i, database, account)
	if err != nil {
		return err
	}
	if tlsIdentity != "" {
		var persisted bool
		err := tx.QueryRowContext(ctx, `SELECT @@GLOBAL.persisted_globals_load AND EXISTS (
			SELECT 1 FROM performance_schema.persisted_variables WHERE LOWER(VARIABLE_NAME)='super_read_only'
			AND UPPER(VARIABLE_VALUE) IN ('ON','1'))`).Scan(&persisted)
		if err != nil || !writable || !durable || !persisted {
			return ErrScyllaMySQLRuntimeAuthority
		}
		if err := checkScyllaMySQLRuntimeAuthority(ctx, tx, i, grant, decision, tlsIdentity, startup); err != nil {
			return err
		}
		role = scyllaMySQLAuthorityRoleGrants(role)
	}
	if err := checkScyllaMySQLCurrentRuntimeGrants(ctx, tx, database, role); err != nil {
		return err
	}
	var projectCount, scopedProjectCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*), COUNT(CASE WHEN CAST(id AS BINARY)=? THEN 1 END) FROM projects`,
		i.ProjectID).Scan(&projectCount, &scopedProjectCount); err != nil {
		return err
	}
	if projectCount != 1 || scopedProjectCount != 1 {
		return ErrScyllaMySQLRuntimeSession
	}
	if tlsIdentity != "" && startup {
		var outOfScope bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM runs
			WHERE NOT (CAST(JSON_UNQUOTE(JSON_EXTRACT(execution_context, '$.projectId')) AS BINARY) <=> ?))
			OR EXISTS (SELECT 1 FROM run_dispatch_keys WHERE NOT (CAST(project_id AS BINARY) <=> ?))`,
			i.ProjectID, i.ProjectID).Scan(&outOfScope)
		if err != nil || outOfScope {
			return ErrScyllaMySQLRuntimeAuthority
		}
	}
	return tx.Commit()
}

func readScyllaMySQLRuntimeGrantSession(ctx context.Context, q mysqlReverseQueries, i ScyllaMySQLRuntimeSessionIntent,
	database, account string,
) (ScyllaMySQLFirstWriteRoleGrants, ScyllaMySQLFirstWriteGrantRelease, ScyllaMySQLOrdinaryReturnDecision, error) {
	var zero ScyllaMySQLFirstWriteRoleGrants
	var release ScyllaMySQLFirstWriteGrantRelease
	var decision ScyllaMySQLOrdinaryReturnDecision
	if found, err := readStrictMongoMySQLReverseReceipt(ctx, q, scyllaMySQLFirstWriteTable, &release); err != nil || !found {
		return zero, release, decision, ErrScyllaMySQLRuntimeSession
	}
	role, err := scyllaMySQLRuntimeSessionRole(i, release, database, account)
	if err != nil {
		return zero, release, decision, err
	}
	if found, err := readStrictMongoMySQLReverseReceipt(ctx, q, scyllaMySQLOrdinaryReturnTable, &decision); err != nil || !found {
		return zero, release, decision, ErrScyllaMySQLRuntimeSession
	}
	var baseline ScyllaMySQLActivationBaseline
	if found, err := readStrictMongoMySQLReverseReceipt(ctx, q, scyllaMySQLActivationBaselineTable, &baseline); err != nil || !found {
		return zero, release, decision, ErrScyllaMySQLRuntimeSession
	}
	if !scyllaMySQLRuntimeSessionJournals(release, decision, baseline) {
		return zero, release, decision, ErrScyllaMySQLRuntimeSession
	}
	return role, release, decision, nil
}

func checkScyllaMySQLRuntimeAuthority(ctx context.Context, q mysqlReverseQueries, i ScyllaMySQLRuntimeSessionIntent,
	grant ScyllaMySQLFirstWriteGrantRelease, decision ScyllaMySQLOrdinaryReturnDecision, tlsIdentity string, startup bool,
) error {
	want, err := makeScyllaMySQLRuntimeAuthority(ScyllaMySQLRuntimeAuthorityIntent{
		VerifiedGrantSHA256: i.VerifiedGrantSHA256, TLSIdentitySHA256: tlsIdentity,
	}, grant, decision)
	if err != nil {
		return err
	}
	var actual ScyllaMySQLRuntimeAuthority
	ok, err := readStrictMongoMySQLReverseReceipt(ctx, q, scyllaMySQLRuntimeAuthorityTable, &actual)
	digest, hashErr := mysqlReverseReceiptSHA256(actual)
	if err != nil || !ok || actual != want || hashErr != nil || digest != i.AuthoritySHA256 {
		return ErrScyllaMySQLRuntimeAuthority
	}
	var first ScyllaMySQLRuntimeFirstDispatch
	found, err := readStrictMongoMySQLReverseReceipt(ctx, q, scyllaMySQLRuntimeFirstDispatchTable, &first)
	if err != nil || !scyllaMySQLRuntimePhaseAllows(i.Phase, found, startup) {
		return ErrScyllaMySQLRuntimeAuthority
	}
	if !found {
		return nil
	}
	if first.AuthoritySHA256 != digest || first.ProjectID != i.ProjectID || first.DispatchKey == "" ||
		!migrationDigestPattern.MatchString(first.Fingerprint) || first.RunID == "" {
		return ErrScyllaMySQLRuntimeAuthority
	}
	var linked bool
	err = q.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM run_dispatch_keys d JOIN runs r
		ON CAST(r.id AS BINARY)=CAST(d.run_id AS BINARY)
		WHERE CAST(d.project_id AS BINARY)=? AND CAST(d.dispatch_key AS BINARY)=? AND CAST(d.run_id AS BINARY)=?
		AND CAST(d.fingerprint AS BINARY)=?)`, first.ProjectID, first.DispatchKey, first.RunID, first.Fingerprint).Scan(&linked)
	if err != nil || !linked {
		return ErrScyllaMySQLRuntimeAuthority
	}
	return nil
}

func scyllaMySQLRuntimePhaseAllows(phase string, firstDispatch, startup bool) bool {
	return phase == ScyllaMySQLRuntimeFirstWrite && (!startup || !firstDispatch) ||
		phase == ScyllaMySQLRuntimeResume && firstDispatch
}

func scyllaMySQLRuntimeSessionJournals(release ScyllaMySQLFirstWriteGrantRelease, decision ScyllaMySQLOrdinaryReturnDecision,
	baseline ScyllaMySQLActivationBaseline,
) bool {
	decisionSHA, decisionErr := mysqlReverseReceiptSHA256(decision)
	baselineSHA, baselineErr := mysqlReverseReceiptSHA256(baseline)
	m := release.Manifest
	return decisionErr == nil && baselineErr == nil && release.VerifiedDecisionSHA256 == decisionSHA &&
		release.VerifiedBaselineSHA256 == baselineSHA && decision.VerifiedBaselineSHA256 == baselineSHA &&
		decision.Kind == "scylladb-mysql-ordinary-return-decision" && decision.Version == 1 && decision.State == "prepared" &&
		!decision.RuntimeWriterAuthorized && decision.ReleaseSHA256 == mysqlReverseHash(migrations.ExecutionMySQLScyllaOrdinaryReturnRelease) &&
		baseline.Kind == "scylladb-mysql-activation-baseline" && baseline.Version == 1 &&
		!baseline.RuntimeWriterAuthorized && baseline.ReleaseSHA256 == mysqlReverseHash(migrations.ExecutionMySQLScyllaActivationBaselineRelease) &&
		decision.Baseline == baseline && decision.ProspectiveAPI == m.API.Account && baseline.ProspectiveRuntime == m.Worker.Account &&
		baseline.Binding.CandidateIdentitySHA256 == m.CandidateIdentitySHA256 && baseline.Binding.CandidateDatabase == m.Database &&
		baseline.Binding.Source.ProjectID == m.ProjectID
}

func scyllaMySQLRuntimeSessionRole(i ScyllaMySQLRuntimeSessionIntent, release ScyllaMySQLFirstWriteGrantRelease,
	database, account string,
) (ScyllaMySQLFirstWriteRoleGrants, error) {
	var zero ScyllaMySQLFirstWriteRoleGrants
	m := release.Manifest
	digest, err := mysqlReverseReceiptSHA256(release)
	manifestSHA, manifestErr := mysqlReverseReceiptSHA256(m)
	if err != nil || manifestErr != nil || manifestSHA != release.ManifestSHA256 ||
		!i.valid() || digest != i.VerifiedGrantSHA256 || release.Kind != "scylladb-mysql-first-write-grants" ||
		release.Version != 1 || release.State != "grants-verified" || release.RuntimeWriterAuthorized ||
		release.ReleaseSHA256 != mysqlReverseHash(migrations.ExecutionMySQLScyllaFirstWriteGrantsRelease) ||
		m.Version != 1 || m.Scope != scyllaMySQLFirstWriteScope || m.ProjectID != i.ProjectID ||
		m.CandidateIdentitySHA256 != i.CandidateIdentitySHA256 || m.Database != database {
		return zero, ErrScyllaMySQLRuntimeSession
	}
	apiUser, _, _ := strings.Cut(m.API.Account, "@")
	workerUser, _, _ := strings.Cut(m.Worker.Account, "@")
	if apiUser == workerUser || m.API.Role != "api" || m.Worker.Role != "worker" {
		return zero, ErrScyllaMySQLRuntimeSession
	}
	role := m.API
	if i.ProcessRole == "worker" {
		role = m.Worker
	}
	if role.Account != account || !mysqlReverseCandidateAccount(account) || role.TLS != "required" {
		return zero, ErrScyllaMySQLRuntimeSession
	}
	return role, nil
}

func checkScyllaMySQLCurrentRuntimeGrants(ctx context.Context, q mysqlReverseQueries, database string, role ScyllaMySQLFirstWriteRoleGrants) error {
	grants := make(map[string][]string, len(role.Tables))
	if err := checkMySQLReverseGrants(ctx, q, func(grant string) bool {
		return collectScyllaMySQLRuntimeGrant(grants, database, grant)
	}); err != nil {
		return err
	}
	if !exactScyllaFirstWriteTableGrants(role, grants) {
		return ErrScyllaMySQLRuntimeSession
	}
	return nil
}

func collectScyllaMySQLRuntimeGrant(grants map[string][]string, database, grant string) bool {
	privileges, object, ok := mysqlReverseGrantParts(grant)
	if !ok {
		return false
	}
	if privileges == "USAGE" && object == "*.*" {
		return true
	}
	if object == "`performance_schema`.`persisted_variables`" && privileges == "SELECT" && grants[scyllaMySQLRuntimePersistedFenceGrant] == nil {
		grants[scyllaMySQLRuntimePersistedFenceGrant] = []string{"SELECT"}
		return true
	}
	table, ok := strings.CutPrefix(object, quoteMySQLReverseName(database)+".`")
	if !ok || !strings.HasSuffix(table, "`") {
		return false
	}
	table = strings.TrimSuffix(table, "`")
	if !scyllaMySQLBusinessTablePattern.MatchString(table) || grants[table] != nil {
		return false
	}
	parts := strings.Split(privileges, ", ")
	for _, privilege := range parts {
		switch privilege {
		case "SELECT", "INSERT", "UPDATE", "DELETE":
		default:
			return false
		}
	}
	slices.Sort(parts)
	grants[table] = parts
	return true
}
