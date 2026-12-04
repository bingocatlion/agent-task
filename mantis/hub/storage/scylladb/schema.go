// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	_ "embed"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

const (
	catalogVersion = len(catalogMigrations)
	preparedState  = "prepared"
	appliedState   = "applied"
)

//go:embed migrations/001_lease_catalog.cql
var catalogCQL string

//go:embed migrations/002_tenant_protection.cql
var tenantProtectionCQL string

//go:embed migrations/003_node_incarnation.cql
var nodeIncarnationCQL string

//go:embed migrations/004_migration_ownership.cql
var ownershipDDL string

type catalogRecord struct {
	Version               int
	Digest, State         string
	PreparedAt, AppliedAt time.Time
}

type catalogColumn struct {
	Type, Kind, Order string
	Position          int
}

type catalogTable struct {
	name    string
	columns map[string]catalogColumn
}

type tableShape struct {
	defaultTTL int
	columns    map[string]catalogColumn
}

var baselineCatalogTables = []catalogTable{
	{"schema_migrations", map[string]catalogColumn{
		"scope":       {"text", "partition_key", "none", 0},
		"version":     {"int", "clustering", "asc", 0},
		"sha256":      {"text", "regular", "none", -1},
		"state":       {"text", "regular", "none", -1},
		"prepared_at": {"timestamp", "regular", "none", -1},
		"applied_at":  {"timestamp", "regular", "none", -1},
	}},
	{"tenant_heads", map[string]catalogColumn{
		"tenant_id":     {"text", "partition_key", "none", 0},
		"revision":      {"bigint", "regular", "none", -1},
		"storage_epoch": {"bigint", "regular", "none", -1},
		"root_ref":      {"text", "regular", "none", -1},
		"committed_at":  {"timestamp", "regular", "none", -1},
	}},
	{"immutable_nodes", map[string]catalogColumn{
		"tenant_id":      {"text", "partition_key", "none", 0},
		"bucket":         {"int", "partition_key", "none", 1},
		"node_ref":       {"text", "clustering", "asc", 0},
		"content_sha256": {"text", "regular", "none", -1},
		"body":           {"blob", "regular", "none", -1},
		"created_at":     {"timestamp", "regular", "none", -1},
	}},
}

var tenantProtectionTable = catalogTable{"tenant_protection", map[string]catalogColumn{
	"tenant_id": {"text", "partition_key", "none", 0},
	"revision":  {"bigint", "regular", "none", -1},
	"body":      {"blob", "regular", "none", -1},
}}

// catalogBackend performs the native CQL operations needed by the migration.
type catalogBackend interface {
	observe(context.Context) (Report, error)
	createKeyspace(context.Context) error
	tableShape(context.Context, string) (*tableShape, error)
	applyCatalogDDL(context.Context, string) error
	awaitCatalogAgreement(context.Context) error
	readLedger(context.Context, bool) ([]catalogRecord, error)
	prepare(context.Context, int, string) error
	seal(context.Context, int, string) (bool, error)
}

// Schema manages the versioned CQL catalog of a ScyllaDB installation.
type Schema struct {
	db         catalogBackend
	close      func()
	migrations []catalogMigration
	ownership  *migrationLeaseCoordinator
	instanceID string
}

var _ storage.SchemaOps = (*Schema)(nil)

func (s *Schema) Close() error {
	s.close()
	return nil
}

type catalogMigration struct {
	filename string
	script   string
	tables   []catalogTable
	// Additive steps record the last accepted shape of each table they alter.
	previous map[string]catalogTable
}

var immutableNodesV3 = func() catalogTable {
	prior := baselineCatalogTables[2]
	columns := maps.Clone(prior.columns)
	columns["incarnation"] = catalogColumn{"text", "regular", "none", -1}
	return catalogTable{name: prior.name, columns: columns}
}()

var ownershipCatalogTable = catalogTable{"schema_migration_ownership", map[string]catalogColumn{
	"version":     {"int", "partition_key", "none", 0},
	"sha256":      {"text", "regular", "none", -1},
	"revision":    {"bigint", "regular", "none", -1},
	"lease_until": {"timestamp", "regular", "none", -1},
	"attempts":    {"blob", "regular", "none", -1},
}}

var catalogMigrations = [...]catalogMigration{
	{filename: "001_lease_catalog.cql", script: catalogCQL, tables: baselineCatalogTables},
	{filename: "002_tenant_protection.cql", script: tenantProtectionCQL, tables: []catalogTable{tenantProtectionTable}},
	{filename: "003_node_incarnation.cql", script: nodeIncarnationCQL, tables: []catalogTable{immutableNodesV3},
		previous: map[string]catalogTable{"immutable_nodes": baselineCatalogTables[2]}},
	{filename: "004_migration_ownership.cql", script: ownershipDDL, tables: []catalogTable{ownershipCatalogTable}},
}

func (s *Schema) migrationPlan() []catalogMigration {
	if s.migrations != nil {
		return s.migrations
	}
	return catalogMigrations[:]
}

func (m catalogMigration) digest() string { return contentRef([]byte(m.script)) }

func (m catalogMigration) statements() ([]string, error) {
	statements := strings.Split(strings.TrimSpace(m.script), ";")
	if len(statements) != len(m.tables)+1 || statements[len(statements)-1] != "" {
		return nil, errors.New("invalid embedded ScyllaDB catalog statements")
	}
	for i, table := range m.tables {
		statements[i] = strings.TrimSpace(statements[i])
		prefix := "CREATE TABLE IF NOT EXISTS @keyspace@." + table.name + " ("
		if _, alters := m.previous[table.name]; alters {
			prefix = "ALTER TABLE @keyspace@." + table.name + " ADD "
		}
		if !strings.HasPrefix(statements[i], prefix) {
			return nil, errors.New("embedded ScyllaDB catalog does not match audited tables")
		}
	}
	return statements[:len(m.tables)], nil
}

func inspectCatalogLedger(rows []catalogRecord, plan []catalogMigration) (storage.MigrationStatus, error) {
	status := storage.MigrationStatus{TargetVersion: len(plan), History: []storage.MigrationRecord{}}
	if len(rows) > len(plan) {
		return storage.MigrationStatus{}, errors.New("ScyllaDB migration ledger contains an unsupported version")
	}
	for i, migration := range plan {
		record := storage.MigrationRecord{Version: i + 1, Filename: migration.filename, SHA256: migration.digest(),
			Origin: "scylladb-cql", State: "pending"}
		if i >= len(rows) {
			status.Pending = append(status.Pending, record)
			continue
		}
		row := rows[i]
		if row.Version != record.Version {
			return storage.MigrationStatus{}, errors.New("ScyllaDB migration ledger contains an unsupported version or gap")
		}
		if row.Digest != record.SHA256 || row.PreparedAt.IsZero() {
			return storage.MigrationStatus{}, errors.New("ScyllaDB migration ledger does not match the embedded CQL")
		}
		record.State = row.State
		switch {
		case row.State == preparedState && row.AppliedAt.IsZero() && i == len(rows)-1:
			record.RecordedAt = row.PreparedAt.UTC().Format(time.RFC3339Nano)
			status.Pending = append(status.Pending, record)
		case row.State == appliedState && !row.AppliedAt.IsZero():
			record.RecordedAt = row.AppliedAt.UTC().Format(time.RFC3339Nano)
			status.Version = record.Version
			status.History = append(status.History, record)
		default:
			return storage.MigrationStatus{}, errors.New("ScyllaDB migration ledger contains an invalid state")
		}
	}
	return status, nil
}

// Audit reads the ledger and verifies the catalog without issuing mutations.
func (s *Schema) Audit(ctx context.Context) (storage.MigrationStatus, error) {
	report, err := s.db.observe(ctx)
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	status, err := s.status(ctx, report, false)
	if err != nil || !report.KeyspaceReplicationVerified {
		return status, err
	}
	return s.auditMigrationOwnership(ctx, status)
}

func (s *Schema) status(ctx context.Context, report Report, serial bool) (storage.MigrationStatus, error) {
	plan := s.migrationPlan()
	if !report.KeyspaceReplicationVerified {
		return inspectCatalogLedger(nil, plan)
	}
	ledger := baselineCatalogTables[0]
	ledgerExists, err := s.checkTable(ctx, ledger)
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	var rows []catalogRecord
	if ledgerExists {
		rows, err = s.db.readLedger(ctx, serial)
		if err != nil {
			return storage.MigrationStatus{}, err
		}
	}
	status, err := inspectCatalogLedger(rows, plan)
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	if err := s.auditCatalogTables(ctx, ledger.name, plan, len(rows), status.Version); err != nil {
		// A concurrent migrator may have advanced or created the ledger after inspection.
		if !serial {
			return s.status(ctx, report, true)
		}
		return storage.MigrationStatus{}, err
	}
	return status, nil
}

type catalogTableStage struct {
	table, previous catalogTable
	version         int
}

func (s *Schema) auditCatalogTables(ctx context.Context, ledger string, plan []catalogMigration, recorded, applied int) error {
	stages := make(map[string]catalogTableStage)
	var order []string
	for i, migration := range plan {
		for _, table := range migration.tables {
			if table.name == ledger {
				continue
			}
			_, known := stages[table.name]
			if known && i >= recorded {
				continue
			}
			if !known {
				order = append(order, table.name)
			}
			stages[table.name] = catalogTableStage{table: table, previous: migration.previous[table.name], version: i + 1}
		}
	}
	for _, name := range order {
		stage := stages[name]
		shape, err := s.db.tableShape(ctx, name)
		if err != nil {
			return err
		}
		if shape == nil {
			if stage.version <= applied || stage.previous.name != "" {
				return fmt.Errorf("ScyllaDB applied catalog is missing table %s", name)
			}
			continue
		}
		// The ownership table, like the legacy ledger, must exist before the first DDL attempt.
		if stage.version > recorded && name != ownershipCatalogTable.name {
			return errors.New("ScyllaDB found managed tables without a migration record")
		}
		if stage.table.matches(shape) || (stage.version > applied && stage.previous.matches(shape)) {
			continue
		}
		return fmt.Errorf("ScyllaDB catalog shape differs for %s", name)
	}
	return nil
}

func (table catalogTable) matches(shape *tableShape) bool {
	return table.name != "" && shape != nil && shape.defaultTTL == 0 && maps.Equal(shape.columns, table.columns)
}

func (s *Schema) checkTable(ctx context.Context, table catalogTable) (bool, error) {
	shape, err := s.db.tableShape(ctx, table.name)
	if err != nil || shape == nil {
		return false, err
	}
	if !table.matches(shape) {
		return false, fmt.Errorf("ScyllaDB catalog shape differs for %s", table.name)
	}
	return true, nil
}

// Migrate applies the additive catalog and reconciles an uncertain LWT by a serial read.
func (s *Schema) Migrate(ctx context.Context) (storage.MigrationStatus, error) {
	plan := s.migrationPlan()
	steps := make([][]string, len(plan))
	for i, migration := range plan {
		statements, err := migration.statements()
		if err != nil {
			return storage.MigrationStatus{}, err
		}
		steps[i] = statements
	}
	report, err := s.db.observe(ctx)
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	if !report.KeyspaceReplicationVerified {
		if err := s.db.createKeyspace(ctx); err != nil {
			return storage.MigrationStatus{}, err
		}
		report, err = s.db.observe(ctx)
		if err != nil {
			return storage.MigrationStatus{}, err
		}
		if !report.KeyspaceReplicationVerified {
			return storage.MigrationStatus{}, errors.New("ScyllaDB keyspace creation could not be verified")
		}
	}
	status, err := s.status(ctx, report, false)
	if err != nil {
		return status, err
	}
	if status.Version == status.TargetVersion {
		return s.auditMigrationOwnership(ctx, status)
	}
	if err := s.applyAndCheckTable(ctx, baselineCatalogTables[0], catalogTable{}, steps[0][0]); err != nil {
		return storage.MigrationStatus{}, err
	}
	if err := s.prepareMigrationOwnership(ctx); err != nil {
		return storage.MigrationStatus{}, err
	}
	instance := "scylla-" + strings.ToLower(rand.Text())
	if s.instanceID != "" {
		instance = s.instanceID
	}
	var receipts []storage.MigrationRecord
stages:
	for len(status.Pending) != 0 {
		pending := status.Pending[0]
		owner := migrationOwner{instance: instance, batch: strings.ToLower(rand.Text())}
		claim, err := s.waitForMigration(ctx, pending, owner)
		if err != nil {
			return storage.MigrationStatus{}, err
		}
		if pending.State != preparedState {
			prepareErr := s.db.prepare(ctx, pending.Version, pending.SHA256)
			status, err = s.status(ctx, report, true)
			if err != nil {
				if claim == migrationAcquired {
					return status, s.failMigration(ctx, pending, owner, errors.Join(prepareErr, err))
				}
				return status, errors.Join(prepareErr, err)
			}
			if status.Version >= pending.Version {
				continue
			}
			if status.Pending[0].State != preparedState {
				cause := errors.Join(errors.New("ScyllaDB migration preparation could not be confirmed"), prepareErr)
				if claim == migrationAcquired {
					return storage.MigrationStatus{}, s.failMigration(ctx, pending, owner, cause)
				}
				return storage.MigrationStatus{}, cause
			}
		}
		stage := pending.Version - 1
		if ddlErr := s.completeMigrationDDL(ctx, pending, plan, steps[stage], owner, claim); ddlErr != nil {
			latest, readErr := s.status(ctx, report, true)
			if readErr == nil && latest.Version >= pending.Version {
				status = latest
				continue stages
			}
			return storage.MigrationStatus{}, errors.Join(ddlErr, readErr)
		}
		recorded, sealErr := s.db.seal(ctx, pending.Version, pending.SHA256)
		status, err = s.status(ctx, report, true)
		if err != nil {
			return storage.MigrationStatus{}, err
		}
		if status.Version < pending.Version {
			return storage.MigrationStatus{}, errors.Join(errors.New("ScyllaDB migration seal could not be confirmed"), sealErr)
		}
		if sealErr == nil && recorded {
			receipts = append(receipts, status.History[stage])
		}
	}
	status.Recorded = receipts
	return s.auditMigrationOwnership(ctx, status)
}

func (s *Schema) completeMigrationDDL(ctx context.Context, pending storage.MigrationRecord, plan []catalogMigration,
	statements []string, owner migrationOwner, claim migrationClaim) error {
	if claim == migrationComplete {
		// A previous holder finished the DDL but may have lost its legacy-ledger seal reply.
		return s.auditCatalogTables(ctx, baselineCatalogTables[0].name, plan, pending.Version, pending.Version)
	}
	migration := plan[pending.Version-1]
	for i, table := range migration.tables {
		if s.ownership != nil {
			if err := s.ownership.renewMigration(ctx, pending.Version, pending.SHA256, owner); err != nil {
				return err
			}
		}
		if err := s.applyAndCheckTable(ctx, table, migration.previous[table.name], statements[i]); err != nil {
			return s.failMigration(ctx, pending, owner, err)
		}
	}
	if err := s.db.awaitCatalogAgreement(ctx); err != nil {
		return s.failMigration(ctx, pending, owner, err)
	}
	if s.ownership == nil {
		return nil
	}
	return s.ownership.finishMigration(ctx, pending.Version, pending.SHA256, owner, appliedState)
}

func (s *Schema) applyAndCheckTable(ctx context.Context, table, previous catalogTable, statement string) error {
	shape, err := s.db.tableShape(ctx, table.name)
	if err != nil || table.matches(shape) {
		return err
	}
	if (shape != nil || previous.name != "") && !previous.matches(shape) {
		return fmt.Errorf("ScyllaDB catalog shape differs for %s", table.name)
	}
	ddlErr := s.db.applyCatalogDDL(ctx, statement)
	shape, err = s.db.tableShape(ctx, table.name)
	if err == nil && table.matches(shape) {
		// A lost response or a concurrent ALTER is acceptable only after agreement.
		return nil
	}
	return errors.Join(fmt.Errorf("ScyllaDB could not confirm table %s", table.name), ddlErr, err)
}

func (s *Schema) Identity(ctx context.Context) (storage.Identity, error) {
	report, err := s.db.observe(ctx)
	if err != nil {
		return storage.Identity{}, err
	}
	status, err := s.status(ctx, report, false)
	if err != nil {
		return storage.Identity{}, err
	}
	return storage.Identity{Engine: "scylladb", EngineVersion: report.EngineVersion, SchemaVersion: status.Version, TargetVersion: status.TargetVersion}, nil
}
