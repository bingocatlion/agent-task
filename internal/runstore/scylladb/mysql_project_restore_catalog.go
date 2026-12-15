// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	scyllaProjectRestoreCatalogVersion = 26
	scyllaProjectRestoreCatalogFile    = "026_execution_mysql_project_restore.cql"
	scyllaProjectRestoreTable          = "mantis_execution_mysql_project_restore"
)

//go:embed restore_migrations/026_execution_mysql_project_restore.cql
var scyllaProjectRestoreCQL string

type scyllaProjectRestoreCatalog struct {
	record  catalogRecord
	tableID gocql.UUID
}

type MySQLScyllaProjectRestoreCatalogReceipt struct {
	Kind             string     `json:"kind"`
	Version          int        `json:"version"`
	ReleaseSHA256    string     `json:"releaseSha256"`
	RestoreJournalID gocql.UUID `json:"restoreJournalId"`
	AuditSHA256      string     `json:"auditSha256"`
}

func readProjectRestoreCatalogPlan() ([]catalogMigration, error) {
	plan, err := readCatalogPlan()
	statement, ok := strings.CutSuffix(strings.TrimSpace(scyllaProjectRestoreCQL), ";")
	if err != nil || len(plan) != mySQLReverseSourceCatalog || !ok || strings.Contains(statement, ";") ||
		!strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+scyllaProjectRestoreTable+" (") {
		return nil, errors.New("ScyllaDB project restore requires its exact embedded v26 catalog plan")
	}
	table := catalogTable{name: scyllaProjectRestoreTable, comment: "mantis-execution:mysql-project-restore:v26",
		columns: catalogColumns("scope", "text", map[string]string{"receipt": "blob"})}
	step := catalogMigration{Migration: executionstorage.Migration{Version: scyllaProjectRestoreCatalogVersion,
		Filename: scyllaProjectRestoreCatalogFile, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(scyllaProjectRestoreCQL)))},
		tables: []catalogTable{table}, statements: []string{statement}}
	return append(plan, step), nil
}

func (target *mySQLScyllaTarget) restoreJournalTable() string {
	return qualifiedTable(target.candidate.Administrator.Keyspace, scyllaProjectRestoreTable)
}

func (target *mySQLScyllaTarget) loadProjectRestoreCatalog(ctx context.Context, installing bool) error {
	plan, err := readProjectRestoreCatalogPlan()
	if err != nil {
		return err
	}
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	if err := db.checkKeyspace(ctx); err != nil {
		return err
	}
	state, err := db.inspect(ctx, plan)
	if err != nil || state.audit.Version != scyllaProjectRestoreCatalogVersion && !(installing && state.audit.Version == mySQLReverseSourceCatalog) {
		return errors.New("ScyllaDB project restore requires the exact dedicated v25/v26 restore catalog")
	}
	evidence := &scyllaProjectRestoreCatalog{}
	if state.audit.Version == scyllaProjectRestoreCatalogVersion || len(state.audit.Attempts) != 0 {
		evidence.record, err = db.serialRecord(ctx, scyllaProjectRestoreCatalogVersion)
		if err != nil || evidence.record.version != scyllaProjectRestoreCatalogVersion ||
			evidence.record.filename != plan[mySQLReverseSourceCatalog].Filename ||
			evidence.record.digest != plan[mySQLReverseSourceCatalog].SHA256 {
			return errors.New("ScyllaDB project restore could not independently confirm its v26 catalog receipt")
		}
	}
	if state.audit.Version == scyllaProjectRestoreCatalogVersion && evidence.record.state != catalogApplied {
		return errors.New("ScyllaDB project restore v26 catalog is not durably applied")
	}
	if evidence.record.version != 0 {
		present, err := db.checkTable(ctx, plan[mySQLReverseSourceCatalog].tables[0])
		if err != nil || !present && evidence.record.state == catalogApplied {
			return errors.New("ScyllaDB project restore journal differs from its audited v26 shape")
		}
		if present {
			evidence.tableID, err = target.handoffTableID(ctx, db.keyspace, scyllaProjectRestoreTable)
			if err != nil {
				return err
			}
		}
	}
	target.restoreCatalog = evidence
	return nil
}

func (catalog scyllaProjectRestoreCatalog) matchCatalogRow(columns []string, cells []reverseSourceCell) (bool, error) {
	row := ScyllaMySQLReverseNativeRow{Columns: columns, Cells: make([][]byte, len(cells))}
	for i, cell := range cells {
		row.Cells[i] = cell.data
	}
	if row.number("version") != scyllaProjectRestoreCatalogVersion {
		return false, nil
	}
	record := catalog.record
	applied := row.number("applied_at") == record.appliedAt.UnixMilli()
	if record.appliedAt.IsZero() {
		applied = row.cell("applied_at") == nil
	}
	if record.version != scyllaProjectRestoreCatalogVersion || row.text("filename") != record.filename ||
		row.text("sha256") != record.digest || row.text("batch_id") != record.batch || row.text("state") != record.state ||
		row.number("started_at") != record.startedAt.UnixMilli() || !applied {
		return false, errors.New("ScyllaDB project restore catalog record changed in the sealed v25 projection")
	}
	return true, nil
}

func (target *mySQLScyllaTarget) checkProjectRestoreSnapshotOffline(ctx context.Context, project string, tables []string) error {
	previous := *target.restoreCatalog
	if err := target.loadProjectRestoreCatalog(ctx, target.handoff.restoreInstalling); err != nil {
		return err
	}
	if previous != *target.restoreCatalog {
		return errors.New("ScyllaDB project restore catalog identity changed while verifying the sealed snapshot")
	}
	if target.restoreCatalog.tableID != (gocql.UUID{}) {
		tables = append(tables, scyllaProjectRestoreTable)
	}
	if err := target.checkHandoffOffline(ctx, "MySQL project restore", tables); err != nil {
		return err
	}
	if err := target.checkSingleHandoffProject(ctx, project); err != nil {
		return err
	}
	return target.checkRestoreJournalRows(ctx)
}

func (target *mySQLScyllaTarget) checkRestoreJournalRows(ctx context.Context) error {
	if target.restoreCatalog.tableID == (gocql.UUID{}) {
		if len(target.restoreRecords) != 0 {
			return errors.New("ScyllaDB project restore journal is missing")
		}
		return nil
	}
	rows := target.runs.query(ctx, "SELECT scope,receipt,TTL(receipt) FROM "+target.restoreJournalTable()+" LIMIT 3").
		Consistency(gocql.LocalQuorum).Iter()
	seen := make(map[string]bool)
	var scope string
	var raw []byte
	var ttl reverseSourceCell
	for rows.Scan(&scope, &raw, &ttl) {
		expected := target.restoreRecords[scope]
		if seen[scope] || len(expected) == 0 || !bytes.Equal(expected, raw) || ttl.data != nil {
			return errors.Join(errors.New("ScyllaDB project restore found extra, changed or TTL-managed journal records"), rows.Close())
		}
		seen[scope] = true
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for scope, raw := range target.restoreRecords {
		if len(raw) != 0 && !seen[scope] {
			return errors.New("ScyllaDB project restore journal is missing exact immutable records")
		}
	}
	return nil
}

// InstallMySQLScyllaProjectRestoreCatalog is an explicit isolated maintenance
// action. Normal v25 catalogs and runtime startup never select this plan.
func InstallMySQLScyllaProjectRestoreCatalog(ctx context.Context, candidate MySQLScyllaCandidate, original, returned *sql.DB,
	handoff MySQLScyllaHandoffIntent, intent MySQLScyllaProjectRestoreIntent,
) (MySQLScyllaProjectRestoreCatalogReceipt, error) {
	var zero, result MySQLScyllaProjectRestoreCatalogReceipt
	if err := validateMySQLScyllaReturnIntent(candidate, handoff, intent.Return); err != nil {
		return zero, err
	}
	if candidate.Administrator.Password == "" || original == nil || returned == nil ||
		!validScyllaProjectRestoreIntent(candidate, handoff, intent) {
		return zero, errors.New("ScyllaDB v26 restore catalog requires separate maintenance credentials and both frozen MySQL stores")
	}
	admin, err := OpenConnection(ctx, candidate.Administrator)
	if err != nil {
		return zero, err
	}
	defer admin.Close()
	target := mySQLScyllaTarget{candidate: candidate, admin: admin, identity: handoff.Stage.TargetIdentitySHA256,
		runs: versionedRunsRepo(admin, candidate.Administrator.Keyspace, catalogMySQLHandoffVersion),
		handoff: &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true, returnAuditor: intent.Return.ScyllaAuditor,
			returnRestorer: intent.Restorer, restoreInstalling: true}}
	if err := target.loadProjectRestoreCatalog(ctx, true); err != nil {
		return zero, err
	}
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, intent.Return, true); err != nil {
		return zero, err
	}
	err = executionstorage.WithMySQLMongoReverseBaselineIdentity(ctx, original, handoff.sourceBinding(),
		func(originalUUID string, _ executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
			recheckOriginal func(context.Context) error,
		) error {
			return executionstorage.WithScyllaMySQLRestoreProjectEvidence(ctx, returned, intent.Return, intent.AuthorizationSHA256,
				intent.AuditSHA256, originalUUID, baseline,
				func(evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheckCandidate func(context.Context) error) error {
					var err error
					result, err = target.installRestoreCatalog(ctx, intent, evidence, func(ctx context.Context) error {
						if err := recheckOriginal(ctx); err != nil {
							return err
						}
						return recheckCandidate(ctx)
					})
					return err
				})
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (target *mySQLScyllaTarget) installRestoreCatalog(ctx context.Context, intent MySQLScyllaProjectRestoreIntent,
	evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheck func(context.Context) error,
) (MySQLScyllaProjectRestoreCatalogReceipt, error) {
	var zero MySQLScyllaProjectRestoreCatalogReceipt
	if err := target.checkRestoreBinding(intent, evidence.Audit); err != nil {
		return zero, err
	}
	project := evidence.Audit.Binding.Source.ProjectID
	plan, err := readProjectRestoreCatalogPlan()
	if err != nil {
		return zero, err
	}
	tables, err := reverseSourceTables()
	if err != nil {
		return zero, err
	}
	before := ScyllaMySQLReverseNativeRow(evidence.NativeProject)
	image := scyllaRestoreProjectImage{old: before, new: before}
	check := func() error {
		_, err := target.verifyRestoreNativeSnapshot(ctx, project, evidence.Audit.NativeSnapshotSHA256, tables, image)
		if err != nil {
			return err
		}
		return recheck(ctx)
	}
	if err := check(); err != nil {
		return zero, err
	}
	if target.restoreCatalog.record.state != catalogApplied {
		db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
		step := plan[mySQLReverseSourceCatalog]
		prepared, err := db.prepare(ctx, step)
		if err != nil {
			return zero, err
		}
		if err := target.loadProjectRestoreCatalog(ctx, true); err != nil {
			return zero, err
		}
		if err := check(); err != nil {
			return zero, err
		}
		if target.restoreCatalog.record.state != catalogApplied {
			if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
				return zero, err
			}
			if err := target.loadProjectRestoreCatalog(ctx, true); err != nil {
				return zero, err
			}
			if err := check(); err != nil {
				return zero, err
			}
			if err := db.seal(ctx, prepared); err != nil {
				return zero, err
			}
		}
		if err := target.loadProjectRestoreCatalog(ctx, false); err != nil {
			return zero, err
		}
		if err := check(); err != nil {
			return zero, err
		}
	}
	return MySQLScyllaProjectRestoreCatalogReceipt{Kind: "scylladb-mysql-project-restore-catalog", Version: scyllaProjectRestoreCatalogVersion,
		ReleaseSHA256: target.restoreCatalog.record.digest, RestoreJournalID: target.restoreCatalog.tableID, AuditSHA256: evidence.Audit.AuditSHA256}, nil
}
