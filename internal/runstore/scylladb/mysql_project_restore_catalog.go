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
	scyllaProjectRestoreCatalogVersion            = 26
	scyllaProjectRestoreCatalogFile               = "026_execution_mysql_project_restore.cql"
	scyllaNativeIssueProjectRestoreCatalogVersion = 27
	scyllaNativeIssueProjectRestoreCatalogFile    = "027_execution_mysql_native_issue_project_restore.cql"
	scyllaProjectRestoreTable                     = "mantis_execution_mysql_project_restore"
)

//go:embed restore_migrations/026_execution_mysql_project_restore.cql
var scyllaProjectRestoreCQL string

//go:embed restore_migrations/027_execution_mysql_native_issue_project_restore.cql
var scyllaNativeIssueProjectRestoreCQL string

type scyllaProjectRestoreCatalog struct {
	sourceCatalog  int
	sourceFormat   int
	restoreVersion int
	record         catalogRecord
	tableID        gocql.UUID
}

func (catalog scyllaProjectRestoreCatalog) matchesSnapshot(catalogVersion, format int) bool {
	return catalog.sourceCatalog == catalogVersion && catalog.sourceFormat == format
}

type MySQLScyllaProjectRestoreCatalogReceipt struct {
	Kind             string     `json:"kind"`
	Version          int        `json:"version"`
	ReleaseSHA256    string     `json:"releaseSha256"`
	RestoreJournalID gocql.UUID `json:"restoreJournalId"`
	AuditSHA256      string     `json:"auditSha256"`
}

func readProjectRestoreCatalogPlan() ([]catalogMigration, error) {
	return readProjectRestoreCatalogPlanForSource(mySQLReverseSourceCatalog)
}

func readProjectRestoreCatalogPlanForSource(sourceCatalog int) ([]catalogMigration, error) {
	var version int
	var filename, cql string
	switch sourceCatalog {
	case mySQLReverseSourceCatalog:
		version, filename, cql = scyllaProjectRestoreCatalogVersion, scyllaProjectRestoreCatalogFile, scyllaProjectRestoreCQL
	case catalogMySQLIssueDispatchVersion:
		version, filename, cql = scyllaNativeIssueProjectRestoreCatalogVersion, scyllaNativeIssueProjectRestoreCatalogFile, scyllaNativeIssueProjectRestoreCQL
	default:
		return nil, errors.New("ScyllaDB project restore requires a supported sealed source catalog")
	}
	plan, err := reverseSourceCatalogPlan(sourceCatalog)
	statement, ok := strings.CutSuffix(strings.TrimSpace(cql), ";")
	if err != nil || len(plan) != version-1 || !ok || strings.Contains(statement, ";") ||
		!strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+scyllaProjectRestoreTable+" (") {
		return nil, fmt.Errorf("ScyllaDB project restore requires its exact embedded v%d catalog plan", version)
	}
	table := catalogTable{name: scyllaProjectRestoreTable, comment: fmt.Sprintf("mantis-execution:mysql-project-restore:v%d", version),
		columns: catalogColumns("scope", "text", map[string]string{"receipt": "blob"})}
	step := catalogMigration{Migration: executionstorage.Migration{Version: version,
		Filename: filename, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(cql)))},
		tables: []catalogTable{table}, statements: []string{statement}}
	return append(plan, step), nil
}

func (target *mySQLScyllaTarget) restoreJournalTable() string {
	return qualifiedTable(target.candidate.Administrator.Keyspace, scyllaProjectRestoreTable)
}

func (target *mySQLScyllaTarget) loadProjectRestoreCatalog(ctx context.Context, installing bool, proofFormat int) error {
	sourceFormat, sourceCatalog := scyllaReturnSnapshotVersions(proofFormat)
	plan, err := readProjectRestoreCatalogPlanForSource(sourceCatalog)
	if err != nil {
		return err
	}
	step := plan[sourceCatalog]
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	if err := db.checkKeyspace(ctx); err != nil {
		return err
	}
	state, err := db.inspect(ctx, plan)
	if err != nil || state.audit.Version != step.Version && !(installing && state.audit.Version == sourceCatalog) {
		return fmt.Errorf("ScyllaDB project restore requires the exact dedicated v%d/v%d restore catalog", sourceCatalog, step.Version)
	}
	evidence := &scyllaProjectRestoreCatalog{sourceCatalog: sourceCatalog, sourceFormat: sourceFormat, restoreVersion: step.Version}
	if state.audit.Version == step.Version || len(state.audit.Attempts) != 0 {
		evidence.record, err = db.serialRecord(ctx, step.Version)
		if err != nil || evidence.record.version != step.Version || evidence.record.filename != step.Filename ||
			evidence.record.digest != step.SHA256 {
			return fmt.Errorf("ScyllaDB project restore could not independently confirm its v%d catalog receipt", step.Version)
		}
	}
	if state.audit.Version == step.Version {
		entry := state.audit.History[sourceCatalog]
		if evidence.record.state != catalogApplied || evidence.record.batch != entry.BatchID ||
			evidence.record.startedAt.IsZero() || evidence.record.appliedAt.Before(evidence.record.startedAt) ||
			catalogTime(evidence.record.appliedAt) != entry.Applied {
			return fmt.Errorf("ScyllaDB project restore v%d catalog is not durably applied", step.Version)
		}
	} else if len(state.audit.Attempts) != 0 {
		entry := state.audit.Attempts[0]
		record := evidence.record
		prepared := record.state == catalogPrepared && record.appliedAt.IsZero()
		applied := record.state == catalogApplied && !record.appliedAt.Before(record.startedAt)
		if !(prepared || applied) || record.batch != entry.BatchID || catalogTime(record.startedAt) != entry.StartedAt {
			return fmt.Errorf("ScyllaDB project restore v%d catalog preparation changed during inspection", step.Version)
		}
	}
	if evidence.record.version != 0 {
		present, err := db.checkTable(ctx, step.tables[0])
		if err != nil || !present && evidence.record.state == catalogApplied {
			return fmt.Errorf("ScyllaDB project restore journal differs from its audited v%d shape", step.Version)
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
	if row.number("version") != int64(catalog.restoreVersion) {
		return false, nil
	}
	record := catalog.record
	applied := row.number("applied_at") == record.appliedAt.UnixMilli()
	if record.appliedAt.IsZero() {
		applied = row.cell("applied_at") == nil
	}
	if record.version != catalog.restoreVersion || row.text("filename") != record.filename ||
		row.text("sha256") != record.digest || row.text("batch_id") != record.batch || row.text("state") != record.state ||
		row.number("started_at") != record.startedAt.UnixMilli() || !applied {
		return false, fmt.Errorf("ScyllaDB project restore catalog record changed in the sealed v%d projection", catalog.sourceCatalog)
	}
	return true, nil
}

func (target *mySQLScyllaTarget) checkProjectRestoreSnapshotOffline(ctx context.Context, project string, tables []string) error {
	if target.restoreCatalog == nil || target.returnBinding == nil || target.handoff == nil {
		return errors.New("ScyllaDB project restore requires its exact catalog and immutable return binding")
	}
	previous := *target.restoreCatalog
	if cutover := target.cutoverCatalog; cutover != nil {
		current, err := target.loadProjectCutoverCatalogForInstall(ctx)
		if err != nil || current != *cutover || target.recommission == nil || current.recommission != target.recommission.catalog {
			return errors.New("ScyllaDB runtime cutover catalog changed while verifying the sealed snapshot")
		}
		tables = append(tables, scyllaProjectRecommissionTable)
		if current.tableID != (gocql.UUID{}) {
			tables = append(tables, scyllaProjectCutoverTable)
		}
	} else if state := target.recommission; state != nil {
		current, err := target.loadProjectRecommissionCatalog(ctx, target.handoff.restoreInstalling)
		if err != nil || current != state.catalog {
			return errors.New("ScyllaDB Worker recommission catalog identity changed while verifying the sealed snapshot")
		}
		if current.tableID != (gocql.UUID{}) {
			tables = append(tables, scyllaProjectRecommissionTable)
		}
	} else {
		if err := target.loadProjectRestoreCatalog(ctx, target.handoff.restoreInstalling, target.returnBinding.binding.Target.Source.Format); err != nil {
			return err
		}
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
// action. Normal catalog installation and runtime startup never select this plan.
func InstallMySQLScyllaProjectRestoreCatalog(ctx context.Context, candidate MySQLScyllaCandidate, original, returned *sql.DB,
	handoff MySQLScyllaHandoffIntent, intent MySQLScyllaProjectRestoreIntent,
) (MySQLScyllaProjectRestoreCatalogReceipt, error) {
	var zero, result MySQLScyllaProjectRestoreCatalogReceipt
	if err := validateMySQLScyllaReturnIntent(candidate, handoff, intent.Return); err != nil {
		return zero, err
	}
	if candidate.Administrator.Password == "" || original == nil || returned == nil ||
		!validScyllaProjectRestoreIntent(candidate, handoff, intent) {
		return zero, errors.New("ScyllaDB restore catalog requires separate maintenance credentials and both frozen MySQL stores")
	}
	proofFormat := intent.Return.Stage.Source.Format
	_, sourceCatalog := scyllaReturnSnapshotVersions(proofFormat)
	admin, err := OpenConnection(ctx, candidate.Administrator)
	if err != nil {
		return zero, err
	}
	defer admin.Close()
	target := mySQLScyllaTarget{candidate: candidate, admin: admin, identity: handoff.Stage.TargetIdentitySHA256,
		runs: versionedRunsRepo(admin, candidate.Administrator.Keyspace, sourceCatalog),
		handoff: &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true, returnAuditor: intent.Return.ScyllaAuditor,
			returnRestorer: intent.Restorer, restoreInstalling: true}}
	if err := target.loadProjectRestoreCatalog(ctx, true, proofFormat); err != nil {
		return zero, err
	}
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, intent.Return, true); err != nil {
		return zero, err
	}
	err = intent.withOriginalBaseline(ctx, original, handoff,
		func(originalUUID string, baseline []executionstorage.MySQLReverseStageRow, recheckOriginal func(context.Context) error) error {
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
	proofFormat := intent.Return.Stage.Source.Format
	sourceCatalog := target.restoreCatalog.sourceCatalog
	plan, err := readProjectRestoreCatalogPlanForSource(sourceCatalog)
	if err != nil {
		return zero, err
	}
	tables, err := reverseSourceTablesForCatalog(sourceCatalog)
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
		step := plan[sourceCatalog]
		prepared, err := db.prepare(ctx, step)
		if err != nil {
			return zero, err
		}
		if err := target.loadProjectRestoreCatalog(ctx, true, proofFormat); err != nil {
			return zero, err
		}
		if err := check(); err != nil {
			return zero, err
		}
		if target.restoreCatalog.record.state != catalogApplied {
			if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
				return zero, err
			}
			if err := target.loadProjectRestoreCatalog(ctx, true, proofFormat); err != nil {
				return zero, err
			}
			if err := check(); err != nil {
				return zero, err
			}
			if err := db.seal(ctx, prepared); err != nil {
				return zero, err
			}
		}
		if err := target.loadProjectRestoreCatalog(ctx, false, proofFormat); err != nil {
			return zero, err
		}
		if err := check(); err != nil {
			return zero, err
		}
	}
	return MySQLScyllaProjectRestoreCatalogReceipt{Kind: "scylladb-mysql-project-restore-catalog", Version: target.restoreCatalog.restoreVersion,
		ReleaseSHA256: target.restoreCatalog.record.digest, RestoreJournalID: target.restoreCatalog.tableID, AuditSHA256: evidence.Audit.AuditSHA256}, nil
}
