// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestScyllaCatalogPreparedVersionStaysPending(t *testing.T) {
	digest := catalogDigest()
	stamp := time.Unix(1770000000, 0).UTC()
	row := catalogRecord{Version: 1, Digest: digest, State: "prepared", PreparedAt: stamp}
	status, err := inspectCatalogLedger([]catalogRecord{row}, catalogMigrations[:1])
	if err != nil || status.Version != 0 || len(status.Pending) != 1 || status.Pending[0].State != "prepared" {
		t.Fatalf("prepared migration advanced the audited version: %+v, %v", status, err)
	}
}

func TestScyllaCatalogResumesAfterDDLInterruption(t *testing.T) {
	db := newFakeCatalog()
	db.interrupt = "immutable_nodes"
	schema := legacyCatalogSchema(db)
	audit, err := schema.Audit(t.Context())
	if err != nil || audit.Version != 0 || len(audit.Pending) != 1 || len(db.writes) != 0 {
		t.Fatalf("empty audit should be read-only: %+v, %v, %v", audit, err, db.writes)
	}
	if _, err := schema.Migrate(t.Context()); err == nil || !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("expected the simulated DDL interruption: %v", err)
	}
	if db.row.State != preparedState || db.shapes["tenant_heads"] == nil || db.shapes["immutable_nodes"] != nil {
		t.Fatalf("partial migration lost the prepared state: %+v, %v", db.row, db.writes)
	}
	audit, err = schema.Audit(t.Context())
	if err != nil || audit.Version != 0 || audit.Pending[0].State != preparedState {
		t.Fatalf("partial DDL incorrectly advanced the version: %+v, %v", audit, err)
	}
	db.interrupt = ""
	db.writes = nil
	status, err := schema.Migrate(t.Context())
	if err != nil || status.Version != 1 || len(status.Recorded) != 1 || status.Recorded[0].SHA256 != catalogDigest() {
		t.Fatalf("resumed migration was not sealed: %+v, %v", status, err)
	}
	if !slices.Equal(db.writes, []string{"immutable_nodes", "seal"}) {
		t.Fatalf("recovery did not reuse the prepared catalog: %v", db.writes)
	}
	db.writes = nil
	status, err = schema.Migrate(t.Context())
	if err != nil || status.Version != 1 || len(status.Recorded) != 0 || len(db.writes) != 0 {
		t.Fatalf("completed catalog was rewritten: %+v, %v, %v", status, err, db.writes)
	}
}

func TestScyllaCatalogReconcilesLWTTimeoutWithoutInventingReceipt(t *testing.T) {
	db := newFakeCatalog()
	db.prepareErr = errors.New("lost prepare reply after commit")
	db.sealErr = errors.New("lost seal reply after commit")
	schema := legacyCatalogSchema(db)
	status, err := schema.Migrate(t.Context())
	if err != nil || status.Version != 1 || len(status.History) != 1 || len(status.Recorded) != 0 {
		t.Fatalf("could not confirm ledger independently of the reply: %+v, %v", status, err)
	}
	if !slices.Equal(db.writes, []string{"keyspace", "schema_migrations", "prepare", "tenant_heads", "immutable_nodes", "seal"}) || db.serialReads != 2 {
		t.Fatalf("expected one attempt and a serial read for each LWT: %v, %d", db.writes, db.serialReads)
	}
}

func TestScyllaCatalogLeavesUnconfirmedSealPending(t *testing.T) {
	db := newFakeCatalog()
	db.dropSeal = true
	schema := legacyCatalogSchema(db)
	if _, err := schema.Migrate(t.Context()); err == nil || !strings.Contains(err.Error(), "seal could not be confirmed") {
		t.Fatalf("unconfirmed migration was accepted: %v", err)
	}
	status, err := schema.Audit(t.Context())
	if err != nil || status.Version != 0 || len(status.Pending) != 1 || status.Pending[0].State != preparedState {
		t.Fatalf("unconfirmed LWT was treated as applied: %+v, %v", status, err)
	}
}

func TestScyllaCatalogRefusesChecksumAndSchemaDrift(t *testing.T) {
	db := newFakeCatalog()
	schema := legacyCatalogSchema(db)
	if _, err := schema.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	db.writes = nil
	db.row.Digest = strings.Repeat("0", 64)
	if _, err := schema.Migrate(t.Context()); err == nil || !strings.Contains(err.Error(), "embedded CQL") {
		t.Fatalf("changed checksum was accepted: %v", err)
	}
	db.row.Digest = catalogDigest()
	db.row.Version++
	if _, err := schema.Audit(t.Context()); err == nil || !strings.Contains(err.Error(), "unsupported version") {
		t.Fatalf("future version was accepted: %v", err)
	}
	db.row.Version--
	db.shapes["tenant_heads"].defaultTTL = 3600
	if _, err := schema.Migrate(t.Context()); err == nil || !strings.Contains(err.Error(), "catalog shape differs") || len(db.writes) != 0 {
		t.Fatalf("authority TTL drift was silently accepted or repaired: %v, %v", err, db.writes)
	}
}

func TestScyllaCatalogRefusesManagedTablesWithoutLedger(t *testing.T) {
	db := newFakeCatalog()
	db.report.KeyspaceReplicationVerified = true
	db.shapes["tenant_heads"] = &tableShape{columns: maps.Clone(baselineCatalogTables[1].columns)}
	schema := legacyCatalogSchema(db)
	if _, err := schema.Migrate(t.Context()); err == nil || !strings.Contains(err.Error(), "without a migration record") || len(db.writes) != 0 {
		t.Fatalf("untracked tenant state was adopted or rewritten: %v, %v", err, db.writes)
	}
}

func TestScyllaCatalogReconcilesLedgerCreatedByConcurrentInitializer(t *testing.T) {
	db := newFakeCatalog()
	first := &Schema{db: db}
	completed, err := first.Migrate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	db.writes = nil
	second := &Schema{db: &beforeLedgerCreation{catalogBackend: db}}
	got, err := second.Migrate(t.Context())
	if err != nil || !slices.Equal(got.History, completed.History) || len(db.writes) != 0 {
		t.Fatalf("concurrent initializer did not reuse the completed migration ledger: %+v, %v, %v", got, err, db.writes)
	}
}

// The second session sees the ledger absent just before its peer creates it.
type beforeLedgerCreation struct {
	catalogBackend
	sawLedger bool
}

func (db *beforeLedgerCreation) tableShape(ctx context.Context, name string) (*tableShape, error) {
	if name == "schema_migrations" && !db.sawLedger {
		db.sawLedger = true
		return nil, nil
	}
	return db.catalogBackend.tableShape(ctx, name)
}

type fakeCatalog struct {
	report              Report
	shapes              map[string]*tableShape
	row                 *catalogRecord
	laterRows           map[int]*catalogRecord
	writes              []string
	serialReads         int
	interrupt           string
	prepareErr, sealErr error
	dropSeal            bool
}

func newFakeCatalog() *fakeCatalog {
	return &fakeCatalog{report: Report{EngineVersion: "test"}, shapes: make(map[string]*tableShape), laterRows: make(map[int]*catalogRecord)}
}

func (db *fakeCatalog) observe(context.Context) (Report, error) { return db.report, nil }

func (db *fakeCatalog) createKeyspace(context.Context) error {
	db.writes = append(db.writes, "keyspace")
	db.report.KeyspaceReplicationVerified = true
	return nil
}

func (db *fakeCatalog) tableShape(_ context.Context, name string) (*tableShape, error) {
	return db.shapes[name], nil
}

func (db *fakeCatalog) applyCatalogDDL(_ context.Context, ddl string) error {
	for _, migration := range catalogMigrations {
		for _, table := range migration.tables {
			prefix := "CREATE TABLE IF NOT EXISTS @keyspace@." + table.name + " ("
			if _, alters := migration.previous[table.name]; alters {
				prefix = "ALTER TABLE @keyspace@." + table.name + " ADD "
			}
			if strings.HasPrefix(ddl, prefix) {
				if db.interrupt == table.name {
					return errors.New("simulated interrupted DDL")
				}
				db.writes = append(db.writes, table.name)
				db.shapes[table.name] = &tableShape{columns: maps.Clone(table.columns)}
				return nil
			}
		}
	}
	return errors.New("unexpected CQL statement")
}

func (db *fakeCatalog) awaitCatalogAgreement(context.Context) error { return nil }

func (db *fakeCatalog) readLedger(_ context.Context, serial bool) ([]catalogRecord, error) {
	if serial {
		db.serialReads++
	}
	var rows []catalogRecord
	if db.row != nil {
		rows = append(rows, *db.row)
	}
	for _, row := range db.laterRows {
		rows = append(rows, *row)
	}
	slices.SortFunc(rows, func(a, b catalogRecord) int { return a.Version - b.Version })
	return rows, nil
}

func (db *fakeCatalog) prepare(_ context.Context, version int, digest string) error {
	db.writes = append(db.writes, "prepare")
	row := &catalogRecord{Version: version, Digest: digest, PreparedAt: time.Unix(1770000000, 0).UTC(), State: preparedState}
	if version == 1 && db.row == nil {
		db.row = row
	} else if version > 1 && db.laterRows[version] == nil {
		db.laterRows[version] = row
	}
	return db.prepareErr
}

func (db *fakeCatalog) seal(_ context.Context, version int, digest string) (bool, error) {
	db.writes = append(db.writes, "seal")
	if db.dropSeal {
		return false, errors.New("simulated LWT timeout before commit")
	}
	row := db.laterRows[version]
	if version == 1 {
		row = db.row
	}
	if row == nil || row.Digest != digest || row.State != preparedState {
		return false, nil
	}
	row.State = appliedState
	row.AppliedAt = row.PreparedAt.Add(time.Second)
	return db.sealErr == nil, db.sealErr
}

func catalogDigest() string { return catalogMigrations[0].digest() }

func legacyCatalogSchema(db *fakeCatalog) *Schema {
	return &Schema{db: db, migrations: catalogMigrations[:1]}
}

func TestScyllaCatalogUpgradesFromVersionOneWithTheOriginalLedger(t *testing.T) {
	// given
	db := newFakeCatalog()
	schema := &Schema{db: db, migrations: catalogMigrations[:2]}
	db.report.KeyspaceReplicationVerified = true
	for _, table := range baselineCatalogTables {
		db.shapes[table.name] = &tableShape{columns: maps.Clone(table.columns)}
	}
	stamp := time.Unix(1770000000, 0).UTC()
	legacy := catalogRecord{Version: 1, Digest: catalogDigest(), State: appliedState, PreparedAt: stamp, AppliedAt: stamp.Add(time.Second)}
	seed := legacy
	db.row = &seed
	db.interrupt = "tenant_protection"

	// when
	_, err := schema.Migrate(t.Context())

	// then
	if err == nil || !strings.Contains(err.Error(), "interrupted DDL") {
		t.Fatalf("v2 was not attempted: %v", err)
	}
	audit, err := schema.Audit(t.Context())
	if err != nil || audit.Version != 1 || audit.TargetVersion != 2 || len(audit.Pending) != 1 || audit.Pending[0].State != preparedState {
		t.Fatalf("v2 was announced before its table existed: %+v %v", audit, err)
	}
	db.interrupt = ""
	audit, err = schema.Migrate(t.Context())
	if err != nil || audit.Version != 2 || len(audit.History) != 2 || len(audit.Recorded) != 1 || audit.Recorded[0].Version != 2 {
		t.Fatalf("interrupted upgrade did not resume: %+v %v", audit, err)
	}
	if *db.row != legacy || audit.History[0].SHA256 != legacy.Digest {
		t.Fatalf("v1 history was rewritten: %+v", audit)
	}
}

func TestScyllaCatalogFreshInstallAuditsBothVersionsAfterLostReplies(t *testing.T) {
	// given
	db := newFakeCatalog()
	db.prepareErr = errors.New("prepare reply was lost")
	db.sealErr = errors.New("seal reply was lost")
	writer := &Schema{db: db, migrations: catalogMigrations[:2]}

	// when
	applied, err := writer.Migrate(t.Context())

	// then
	if err != nil || applied.Version != 2 || len(applied.History) != 2 || len(applied.Recorded) != 0 ||
		applied.History[0].SHA256 != catalogMigrations[0].digest() || applied.History[1].SHA256 != catalogMigrations[1].digest() {
		t.Fatalf("fresh ordered catalog audit: %+v %v", applied, err)
	}
	reader := &Schema{db: db, migrations: catalogMigrations[:2]}
	if audit, err := reader.Audit(t.Context()); err != nil || !slices.Equal(audit.History, applied.History) {
		t.Fatalf("new instance did not find the original ledger: %+v %v", audit, err)
	}
	if identity, err := reader.Identity(t.Context()); err != nil || identity.Engine != "scylladb" ||
		identity.SchemaVersion != 2 || identity.TargetVersion != 2 {
		t.Fatalf("storage identity omitted the completed upgrade: %+v %v", identity, err)
	}
	db.shapes["tenant_protection"].defaultTTL = 1
	if _, err := reader.Audit(t.Context()); err == nil || !strings.Contains(err.Error(), "catalog shape differs for tenant_protection") {
		t.Fatalf("unexpected protection TTL was accepted: %v", err)
	}
	delete(db.shapes, "tenant_protection")
	if _, err := reader.Audit(t.Context()); err == nil || !strings.Contains(err.Error(), "applied catalog is missing table tenant_protection") {
		t.Fatalf("missing applied table was accepted: %v", err)
	}
}

func TestScyllaCatalogResumesAdditiveNodeUpgradeWithoutRewritingHistory(t *testing.T) {
	// given
	db := newFakeCatalog()
	prior := &Schema{db: db, migrations: catalogMigrations[:2]}
	old, err := prior.Migrate(t.Context())
	if err != nil || old.Version != 2 {
		t.Fatalf("install fixture catalog: %+v %v", old, err)
	}
	db.dropSeal = true
	nodeUpgrade := &Schema{db: db, migrations: catalogMigrations[:3]}

	// when
	_, err = nodeUpgrade.Migrate(t.Context())

	// then
	if err == nil || !strings.Contains(err.Error(), "seal could not be confirmed") {
		t.Fatalf("new catalog skipped interruption: %v", err)
	}
	status, err := nodeUpgrade.Audit(t.Context())
	if err != nil || status.Version != 2 || status.TargetVersion != 3 || len(status.Pending) != 1 || status.Pending[0].State != preparedState {
		t.Fatalf("interrupted ALTER was treated as applied: %+v %v", status, err)
	}
	db.dropSeal = false
	db.writes = nil
	got, err := nodeUpgrade.Migrate(t.Context())
	if err != nil || got.Version != 3 || !slices.Equal(got.History[:2], old.History) ||
		len(got.Recorded) != 1 || got.Recorded[0].Version != 3 || !slices.Equal(db.writes, []string{"seal"}) {
		t.Fatalf("resume replayed ALTER or rewrote prior history: %+v %v %v", got, err, db.writes)
	}
	delete(db.shapes["immutable_nodes"].columns, "incarnation")
	if _, err := nodeUpgrade.Audit(t.Context()); err == nil || !strings.Contains(err.Error(), "catalog shape differs for immutable_nodes") {
		t.Fatalf("applied column drift was accepted: %v", err)
	}
}
