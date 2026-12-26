// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"
	"agentflow/migrations"
)

const scyllaReverseCandidateFixtureDSN = scyllaMigrationFixturePrefix + "REVERSE_CANDIDATE_DSN"
const scyllaReverseFixtureJournal = "execution_scylladb_reverse_migration_batches"
const scyllaReverseFixtureArchive = "execution_scylladb_reverse_native_rows"

func markSQL065FixturePhase(t *testing.T, phase string) {
	t.Helper()
	t.Logf("SQL065 fixture phase=%s", phase)
}

func (f mysqlScyllaHandoffFixture) testScyllaReverseCandidate(t *testing.T, dsn string, plan scylladb.ScyllaMySQLReversePlan, run domain.Run, reworked bool, chainTasks ...domain.RunnerTask) {
	markSQL065FixturePhase(t, "candidate-bootstrap")
	ctx := t.Context()
	var originalUUID string
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&originalUUID); err != nil {
		t.Fatal(err)
	}
	candidate := prepareScyllaReverseCandidateFixture(t, dsn, originalUUID, 0)
	const writer = "'reverse_e2e_writer'@'%'"
	const reader = "'reverse_e2e_reader'@'%'"
	intent, err := f.intent.ReverseCandidateIntent(candidate.binding, plan.Keyspace, plan.AuthorizationSHA256, plan.FenceSHA256, plan.SourceSHA256, plan.NativeEvidenceSHA256)
	if err != nil {
		t.Fatal(err)
	}
	assertEmpty := func() {
		t.Helper()
		for _, table := range append(append([]string{}, reverseCandidateFixtureRelations...), scyllaReverseFixtureJournal, scyllaReverseFixtureArchive) {
			var count int
			if err := candidate.admin.QueryRowContext(ctx, "SELECT count(*) FROM "+quoteReverseCandidateFixtureName(table)).Scan(&count); err != nil || count != 0 {
				t.Fatalf("failed stage left partial data in %s: %d %v", table, count, err)
			}
		}
	}
	markSQL065FixturePhase(t, "reverse-stage-rollback-probes")
	candidate.exec(t, "ALTER TABLE run_dispatch_keys MODIFY dispatch_key VARCHAR(12) NOT NULL")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if raw, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReverseCandidateStage, false); err == nil ||
		!strings.Contains(err.Error(), "run_dispatch_keys.dispatch_key cannot preserve") || len(raw) != 0 {
		t.Fatalf("candidate did not reject the narrow actual dispatch key before staging: %v", err)
	}
	assertEmpty()
	candidate.exec(t, "ALTER TABLE run_dispatch_keys MODIFY dispatch_key VARCHAR(128) NOT NULL")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	conn := openReverseCandidateFixture(t, candidate.writerDSN)
	lateFailure := errors.New("fixture final source check refusal")
	receipt, err := executionstorage.StageScyllaMySQLReverseCandidate(ctx, conn, intent,
		func(ctx context.Context, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, func(context.Context) error) error) error {
			return scylladb.WithScyllaMySQLReverseCandidateSource(ctx, f.candidate, f.cli.config["VERIFY_PASSWORD"], f.sourceReader, f.intent, intent.Source,
				func(input executionstorage.ScyllaMySQLReverseCandidateInput, recheck func(context.Context) error) error {
					return consume(input, func(ctx context.Context) error {
						if err := recheck(ctx); err != nil {
							return err
						}
						return lateFailure
					})
				})
		})
	conn.Close()
	if !errors.Is(err, lateFailure) || receipt.Kind != "" {
		t.Fatalf("candidate did not roll back the exact late source refusal: %v", err)
	}
	assertEmpty()

	candidate.exec(t, "ALTER TABLE "+scyllaReverseFixtureJournal+" ADD CONSTRAINT scylla_fixture_reject_receipt CHECK (JSON_LENGTH(receipt)=0)")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if raw, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReverseCandidateStage, false); err == nil || !strings.Contains(err.Error(), "error 3819") || len(raw) != 0 {
		t.Fatalf("candidate did not reject the fixture receipt constraint after staging: %v", err)
	}
	assertEmpty()
	candidate.exec(t, "ALTER TABLE "+scyllaReverseFixtureJournal+" DROP CHECK scylla_fixture_reject_receipt")

	markSQL065FixturePhase(t, "reverse-stage-commit")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	staged, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReverseCandidateStage, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(staged, &receipt); err != nil || receipt.Kind != "scylladb-mysql-reverse-stage" || !receipt.RequiresReconciliation ||
		receipt.Source.NativeEvidenceSHA256 != plan.NativeEvidenceSHA256 || receipt.MySQLRows["runs"] != 2 || receipt.NativeRows <= 0 {
		t.Fatalf("candidate did not retain native evidence and typed MySQL rows together: %+v %v", receipt, err)
	}
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if replay, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReverseCandidateStage, true); err != nil || !bytes.Equal(replay, staged) {
		t.Fatalf("same-batch candidate replay unexpectedly needed either source: %v", err)
	}
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if verified, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReverseCandidateVerify, true); err != nil || !bytes.Equal(verified, staged) {
		t.Fatalf("independent source-free readback differs from the immutable receipt: %v", err)
	}
	markSQL065FixturePhase(t, "reconciliation-preflight")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	preflight, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReconciliationPlan, true,
		"-"+scyllaReconcileVerifiedCandidateFlag+"="+scyllaReverseReceiptDigest(staged))
	if err != nil {
		t.Fatal(err)
	}
	tasks, events, timeline, taskWidth, approvals := 2, 2, 2, 71, 1
	if reworked {
		second, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 2)
		tasks, events, timeline, taskWidth = 3, 5, 4, len(second)
	}
	if len(chainTasks) != 0 {
		tasks, events, timeline, taskWidth, approvals = 3, 4, 4, len(chainTasks[0].ID), 2
	}
	var report scylladb.ScyllaMySQLReconciliationPlan
	if err := json.Unmarshal(preflight, &report); err != nil || report.Kind != "scylladb-mysql-reconciliation-preflight" ||
		report.VerifiedStageSHA256 != scyllaReverseReceiptDigest(staged) || !slices.Equal(report.TerminalRunIDs, []string{run.ID}) ||
		report.DormantRunners != 1 || report.TerminalRunnerTasks != tasks || report.RunnerEvents != events || report.ObservedRunTimelineEvents != timeline ||
		report.NodeApprovals != approvals || report.NativeCleanupReceipts != 1 || report.ReleasedQueueTickets != 1 || report.RunnerSessionsToRetire != 1 ||
		report.RunnerEventPrecisionGaps != events || report.NarrowTargetColumns["runner_tasks.id"] != taskWidth ||
		!slices.Contains(report.BlockedBy, "runner-history-materialization") || !slices.Contains(report.BlockedBy, "runner-cleanup-payload-readback") {
		t.Fatalf("reconciliation preflight did not prove terminal history and identify unresolved target behavior: %+v %v", report, err)
	}
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if raw, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReconciliationPlan, true,
		"-"+scyllaReconcileVerifiedCandidateFlag+"="+strings.Repeat("a", 64)); err == nil || len(raw) != 0 {
		t.Fatal("reconciliation preflight accepted an unrelated verified candidate receipt")
	}
	position := 0
	checkpoints := plan.RequiredNativeRows[scyllaReverseCheckpointTable] != 0
	if checkpoints {
		if report.RejectedCheckpoints != 1 || report.CurrentCheckpoints != 1 || !slices.Contains(report.BlockedBy, "workspace-checkpoint-materialization") || !slices.Contains(report.BlockedBy, "workspace-checkpoint-runtime-restore") {
			t.Fatal("preflight did not distinguish the rejected and current archives")
		}
		position = checkReverseCheckpointBytes(t, candidate, run.ID)
	}
	markSQL065FixturePhase(t, "runner-history-catalog")
	f.testScyllaRunnerHistoryCatalog(t, candidate, plan, staged, reader)
	markSQL065FixturePhase(t, "runner-history-materialization")
	f.testScyllaRunnerHistoryMaterialization(t, candidate, intent, plan, staged, writer, reader, reworked, run)
	if len(chainTasks) != 0 {
		f.assertScyllaShellChainReadback(t, candidate, run, chainTasks)
	}

	markSQL065FixturePhase(t, "reverse-candidate-fence")
	var maxArtifactID, maxBlobID int
	if err := candidate.admin.QueryRowContext(ctx, "SELECT MAX(CHAR_LENGTH(id)),MAX(CHAR_LENGTH(blob_id)) FROM run_artifacts WHERE run_id=?", run.ID).
		Scan(&maxArtifactID, &maxBlobID); err != nil || maxArtifactID != 92 || maxBlobID != 80 {
		t.Fatalf("audited MySQL target changed approval identifiers: %d/%d %v", maxArtifactID, maxBlobID, err)
	}
	candidate.exec(t, "UPDATE "+scyllaReverseFixtureArchive+" SET payload = CONCAT(payload, X'20') WHERE `position`="+fmt.Sprint(position))
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if raw, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReverseCandidateVerify, true); err == nil || !strings.Contains(err.Error(), "native evidence") || len(raw) != 0 {
		t.Fatal("independent candidate reader failed to reject changed binary archive contents")
	}
	candidate.exec(t, "UPDATE "+scyllaReverseFixtureArchive+" SET payload = LEFT(payload, OCTET_LENGTH(payload)-1) WHERE `position`="+fmt.Sprint(position))
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	conn = openReverseCandidateFixture(t, candidate.readerDSN)
	if err := executionstorage.CheckMySQLReverseRuntimeStartup(ctx, conn, nil); err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatalf("ordinary MySQL runtime did not observe the offline ScyllaDB candidate guard: %v", err)
	}
	conn.Close()
	f.assertSourceFrozen(t)
	if checkpoints {
		if f.recoveryFixture != nil {
			f.testScyllaReverseReturn(t, candidate, intent, plan, staged, reader, "recovery", run)
		}
		if len(report.RunTimePrecisionGaps) != 0 {
			t.Logf("CHECKPOINT_REWORK verified exact archived Run times and their MySQL projections: %v", report.RunTimePrecisionGaps)
		}
		t.Log("CHECKPOINT_REWORK verified SQL 060 attempt history, exact chunks, current pointer and offline fence")
		return
	}
	if mode := os.Getenv(scyllaReturnFixtureModeEnv); mode != "" {
		f.testScyllaReverseReturn(t, candidate, intent, plan, staged, reader, mode, run)
	}
}

// Return an actual data position so the tamper probe targets a workspace chunk.
func checkReverseCheckpointBytes(t *testing.T, candidate reverseCandidateFixture, runID string) int {
	t.Helper()
	rows, err := candidate.admin.QueryContext(t.Context(), "SELECT `position`,payload FROM "+scyllaReverseFixtureArchive+" ORDER BY `position`")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	chunks := map[string][]byte{}
	position := -1
	for rows.Next() {
		var index int
		var raw []byte
		var row executionstorage.ScyllaMySQLNativeRow
		if err := rows.Scan(&index, &raw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &row); err != nil {
			t.Fatal(err)
		}
		if row.Table != scyllaReverseCheckpointTable {
			continue
		}
		if len(row.Cells) != 6 || string(row.Cells[4]) != runID {
			t.Fatal("unbound archived workspace")
		}
		if bytes.Equal(row.Cells[1], []byte{0xff, 0xff, 0xff, 0xff}) {
			continue
		}
		id := string(row.Cells[0])
		chunks[id] = append(chunks[id], row.Cells[3]...)
		position = index
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(chunks) != 2 {
		t.Fatal("missing archived workspace")
	}
	for attempt := 1; attempt <= 2; attempt++ {
		for id, data := range chunks {
			if bytes.Equal(data, reverseRowsCheckpointBody(t, attempt)) {
				delete(chunks, id)
				break
			}
		}
	}
	if len(chunks) != 0 {
		t.Fatal("independent archived workspace bytes differ from the original captures")
	}
	return position
}

func prepareScyllaReverseCandidateFixture(t *testing.T, dsn, originalUUID string, format int) reverseCandidateFixture {
	t.Helper()
	ctx := t.Context()
	candidate := prepareScyllaReverseCandidateBootstrap(t, dsn, originalUUID)
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if digest, err := executionstorage.ApplyScyllaMySQLReverseCatalog(ctx, candidate.admin,
		candidate.binding.ServerUUID, candidate.binding.Database); err != nil || len(digest) != 64 {
		t.Fatalf("ScyllaDB reverse MySQL candidate release did not become auditable: %v", err)
	}
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if _, err := executionstorage.ApplyScyllaMySQLReverseCatalog(ctx, candidate.admin, candidate.binding.ServerUUID, candidate.binding.Database); err != nil {
		t.Fatalf("could not replay the audited candidate release: %v", err)
	}
	allowScyllaReverseCandidateStaging(t, candidate, format == executionstorage.ScyllaMySQLReverseIssueDispatchFormat)
	return candidate
}

func prepareScyllaReverseCandidateBootstrap(t *testing.T, dsn, originalUUID string) reverseCandidateFixture {
	t.Helper()
	candidate := prepareReverseCandidateFixture(t, dsn, originalUUID)
	database := quoteReverseCandidateFixtureName(candidate.binding.Database)
	const writer = "'reverse_e2e_writer'@'%'"
	candidate.exec(t, "REVOKE INSERT ON "+database+"."+reverseCandidateFixtureJournal+" FROM "+writer)
	candidate.exec(t, "DROP TABLE "+reverseCandidateFixtureJournal)
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	// Exercise the new release's timestamp change even though the shared
	// fixture prepares the legacy reverse manifest's other date columns.
	candidate.exec(t, "ALTER TABLE run_dispatch_keys MODIFY created_at DATETIME(3) NOT NULL")
	return candidate
}

func allowScyllaReverseCandidateStaging(t *testing.T, candidate reverseCandidateFixture, issueDispatch bool) {
	t.Helper()
	database := quoteReverseCandidateFixtureName(candidate.binding.Database)
	const writer = "'reverse_e2e_writer'@'%'"
	const reader = "'reverse_e2e_reader'@'%'"
	for _, account := range []string{writer, reader} {
		candidate.exec(t, "GRANT SHOW DATABASES ON *.* TO "+account)
	}
	tables := []string{scyllaReverseFixtureJournal, scyllaReverseFixtureArchive}
	if issueDispatch {
		tables = append(tables, "issue_dispatch_attempts")
	}
	for _, table := range tables {
		candidate.exec(t, "GRANT INSERT ON "+database+"."+table+" TO "+writer)
	}
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
}

func (f mysqlScyllaHandoffFixture) testScyllaRunnerHistoryCatalog(t *testing.T, candidate reverseCandidateFixture,
	plan scylladb.ScyllaMySQLReversePlan, staged []byte, reader string,
) {
	t.Helper()
	ctx := t.Context()
	verifiedStage := "-" + scyllaReconcileVerifiedCandidateFlag + "=" + scyllaReverseReceiptDigest(staged)
	apply := func(flag string) ([]byte, error) {
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		return f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaRunnerHistoryCatalog, true, scyllaReverseFixtureFormatArgs(plan, flag)...)
	}
	verify := func() ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		return f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReverseCandidateVerify, true, scyllaReverseFixtureFormatArgs(plan)...)
	}
	if raw, err := apply(verifiedStage); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "ordinary accounts unlocked") {
		t.Fatalf("Runner history catalog accepted an unlocked candidate reader: %v", err)
	}
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	if raw, err := apply("-" + scyllaReconcileVerifiedCandidateFlag + "=" + strings.Repeat("a", 64)); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "independently verified candidate stage receipt") {
		t.Fatalf("Runner history catalog accepted an unrelated stage digest: %v", err)
	}

	// Leave the first autocommit step behind, as after an interrupted upgrade.
	createLedger, _, _ := strings.Cut(migrations.ExecutionMySQLScyllaRunnerHistoryRelease, ";")
	candidate.exec(t, createLedger)
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if raw, err := verify(); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "no completed release evidence") {
		t.Fatalf("candidate verification accepted the partial Runner history catalog: %v", err)
	}
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	audit, err := apply(verifiedStage)
	if err != nil {
		t.Fatal(err)
	}
	var receipt executionstorage.ScyllaMySQLRunnerHistoryCatalogReceipt
	if err := json.Unmarshal(audit, &receipt); err != nil || receipt.Kind != "scylladb-mysql-runner-history-catalog" ||
		receipt.Version != 54 || receipt.ReleaseSHA256 != scyllaReverseReceiptDigest([]byte(migrations.ExecutionMySQLScyllaRunnerHistoryRelease)) ||
		receipt.VerifiedStageSHA256 != scyllaReverseReceiptDigest(staged) ||
		receipt.AppliedAt.IsZero() {
		t.Fatalf("Runner history schema installation did not bind its release and candidate stage: %+v %v", receipt, err)
	}
	if replay, err := apply(verifiedStage); err != nil || !bytes.Equal(replay, audit) {
		t.Fatalf("Runner history schema replay changed its installation evidence: %v", err)
	}
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if verified, err := verify(); err != nil || !bytes.Equal(verified, staged) {
		t.Fatalf("independent candidate readback failed after the optional Runner history schema: %v", err)
	}
	candidate.exec(t, "ALTER TABLE runner_task_events MODIFY ts_exact_utc VARCHAR(29) CHARACTER SET ascii COLLATE ascii_bin NULL")
	if raw, err := verify(); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "runner_task_events.ts_exact_utc differs") {
		t.Fatalf("candidate verification accepted changed exact timestamp metadata: %v", err)
	}
	candidate.exec(t, "ALTER TABLE runner_task_events MODIFY ts_exact_utc VARCHAR(30) CHARACTER SET ascii COLLATE ascii_bin NULL")
}

func (f mysqlScyllaHandoffFixture) testScyllaRunnerHistoryMaterialization(t *testing.T, candidate reverseCandidateFixture,
	intent executionstorage.ScyllaMySQLReverseCandidateIntent, plan scylladb.ScyllaMySQLReversePlan, staged []byte,
	writer, reader string, reworked bool, runs ...domain.Run,
) {
	t.Helper()
	ctx := t.Context()
	const journal = "execution_scylladb_reverse_reconciliation"
	verifiedStage := scyllaReverseReceiptDigest(staged)
	invoke := func(action string, sourceFree bool) ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		return f.scyllaReverseCandidateCommand(ctx, candidate, plan, action, sourceFree,
			scyllaReverseFixtureFormatArgs(plan, "-"+scyllaReconcileVerifiedCandidateFlag+"="+verifiedStage)...)
	}
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	catalog, err := invoke(migrationScyllaReconciliationInit, true)
	var release executionstorage.ScyllaMySQLReconciliationCatalogReceipt
	if err != nil || json.Unmarshal(catalog, &release) != nil || release.Kind != "scylladb-mysql-reconciliation-catalog" ||
		release.Version != 55 || release.VerifiedStageSHA256 != verifiedStage ||
		release.ReleaseSHA256 != scyllaReverseReceiptDigest([]byte(migrations.ExecutionMySQLScyllaReconciliationRelease)) {
		t.Fatalf("audit the actual offline reconciliation journal: %v", err)
	}
	checkpoints := plan.RequiredNativeRows[scyllaReverseCheckpointTable] != 0
	relations := []string{"runners", "runner_tasks", "runner_task_events", journal}
	if checkpoints {
		if release.CheckpointVersion != 60 || release.CheckpointReleaseSHA256 != scyllaReverseReceiptDigest([]byte(migrations.ExecutionMySQLScyllaCheckpointRelease)) {
			t.Fatal("catalog did not audit SQL 060")
		}
		if replay, err := invoke(migrationScyllaReconciliationInit, true); err != nil || !bytes.Equal(catalog, replay) {
			t.Fatalf("checkpoint catalog replay changed its release: %v", err)
		}
		relations = append(relations, executionstorage.ScyllaCheckpointHistory, executionstorage.ScyllaCheckpointChunks, executionstorage.ScyllaCheckpointCurrent)
	}
	for _, relation := range relations {
		candidate.exec(t, "GRANT INSERT ON "+quoteReverseCandidateFixtureName(candidate.binding.Database)+"."+relation+" TO "+writer)
	}
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	assertEmpty := func() {
		t.Helper()
		for _, table := range relations {
			var count int
			if err := candidate.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil || count != 0 {
				t.Fatalf("failed reconciliation left rows in %s: %d %v", table, count, err)
			}
		}
	}

	if checkpoints {
		table := quoteReverseCandidateFixtureName(candidate.binding.Database) + "." + executionstorage.ScyllaCheckpointCurrent
		candidate.exec(t, "GRANT UPDATE ON "+table+" TO "+writer)
		if body, err := invoke(migrationScyllaReconciliationStage, false); err == nil || len(body) != 0 {
			t.Fatal("overprivileged checkpoint writer accepted")
		}
		assertEmpty()
		candidate.exec(t, "REVOKE UPDATE ON "+table+" FROM "+writer)
	}
	lateFailure := errors.New("fixture refused final reconciliation source check")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	conn := openReverseCandidateFixture(t, candidate.writerDSN)
	_, err = scylladb.MaterializeScyllaMySQLRunnerHistory(ctx, conn, intent, verifiedStage, true,
		func(ctx context.Context, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, func(context.Context) error) error) error {
			return scylladb.WithScyllaMySQLReverseCandidateSource(ctx, f.candidate, f.cli.config["VERIFY_PASSWORD"], f.sourceReader, f.intent, intent.Source,
				func(input executionstorage.ScyllaMySQLReverseCandidateInput, recheck func(context.Context) error) error {
					return consume(input, func(ctx context.Context) error {
						if err := recheck(ctx); err != nil {
							return err
						}
						return lateFailure
					})
				})
		})
	conn.Close()
	if !errors.Is(err, lateFailure) {
		t.Fatalf("reconciliation did not reach the final check while both sources were fenced: %v", err)
	}
	assertEmpty()
	t.Log("SCYLLA_RECONCILIATION final source fence failure left no partial rows")
	candidate.exec(t, "ALTER TABLE "+journal+" ADD CONSTRAINT scylla_history_fixture_receipt_rejected CHECK (JSON_LENGTH(receipt)=0)")
	if body, err := invoke(migrationScyllaReconciliationStage, false); err == nil || len(body) != 0 || !strings.Contains(err.Error(), "error 3819") {
		t.Fatalf("reconciliation did not roll back the rejected journal insert: %v", err)
	}
	assertEmpty()
	t.Log("SCYLLA_RECONCILIATION rejected journal insert left no partial rows")
	candidate.exec(t, "ALTER TABLE "+journal+" DROP CHECK scylla_history_fixture_receipt_rejected")

	written, err := invoke(migrationScyllaReconciliationStage, false)
	if err != nil {
		t.Fatal(err)
	}
	wantTasks, wantEvents := 2*len(runs), 2*len(runs)
	neverLeased := len(runs) == 1 && runs[0].Status == "cancelled" && runs[0].WorkspaceCleanedAt.IsZero()
	if neverLeased {
		wantTasks, wantEvents = 1, 0
	} else if reworked {
		wantTasks, wantEvents = 3, 5
	} else if len(runs) == 1 && reverseRowsShellChain(runs[0].WorkflowSnapshot) {
		wantTasks, wantEvents = 3, 4
	}
	var receipt executionstorage.ScyllaMySQLReconciliationReceipt
	if err := json.Unmarshal(written, &receipt); err != nil || receipt.Kind != "scylladb-mysql-offline-reconciliation" ||
		receipt.Rows["runners"] != 1 || receipt.Rows["runner_tasks"] != wantTasks || receipt.Rows["runner_task_events"] != wantEvents ||
		receipt.RetiredRunnerSessions != 1 || receipt.VerifiedStageSHA256 != verifiedStage || len(receipt.RunnerHistorySHA256) != 64 ||
		receipt.Source != intent.Source || receipt.NativeSnapshotSHA256 != plan.NativeSnapshotSHA256 || receipt.ReleaseSHA256 != release.ReleaseSHA256 ||
		bytes.Contains(written, []byte(f.nativeRunnerSessionHash())) {
		t.Fatalf("offline reconciliation receipt did not bind the exact retired Runner history: %+v %v", receipt, err)
	}
	if replay, err := invoke(migrationScyllaReconciliationStage, true); err != nil || !bytes.Equal(replay, written) {
		t.Fatalf("offline reconciliation replay changed its immutable receipt: %v", err)
	}
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if verified, err := invoke(migrationScyllaReconciliationVerify, true); err != nil || !bytes.Equal(verified, written) {
		t.Fatalf("independent source-free verification did not match the reconciliation receipt: %v", err)
	}
	t.Log("SCYLLA_RECONCILIATION replay and independent readback reproduced the exact stage receipt")

	if checkpoints {
		if receipt.Version != 2 || receipt.CheckpointVersion != 60 || receipt.CheckpointReleaseSHA256 != scyllaReverseReceiptDigest([]byte(migrations.ExecutionMySQLScyllaCheckpointRelease)) ||
			receipt.Rows[executionstorage.ScyllaCheckpointHistory] != 2 || receipt.Rows[executionstorage.ScyllaCheckpointChunks] != 4 || receipt.Rows[executionstorage.ScyllaCheckpointCurrent] != 1 {
			t.Fatal("missing SQL 060 release or history coordinates")
		}
		verifyCheckpointHistoryFixture(t, candidate, intent, verifiedStage, runs[0], f.recoveryFixture.witness(), func() ([]byte, error) { return invoke(migrationScyllaReconciliationVerify, true) }, written)
	} else if receipt.Version != 1 || receipt.CheckpointVersion != 0 || receipt.CheckpointReleaseSHA256 != "" {
		t.Fatal("ordinary Runner history no longer has the original v1 receipt")
	}
	// The ordinary store's read path is explicitly available for maintenance.
	// Startup uses the separate fenced entry point checked by the full fixture.
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	store, err := repo.OpenMySQLExecution(ctx, candidate.readerDSN)
	if err != nil {
		t.Fatal(err)
	}
	run := runs[0]
	machine, found := store.Runner(run.ExecutionContext.ExecutionRunnerID)
	_, oldSession := store.RunnerSessionByHash(f.nativeRunnerSessionHash())
	tasks := store.RunnerTasks()
	t.Cleanup(store.Close)
	if !found || machine.Status != domain.RunnerStatusOffline || machine.SessionTokenHash != "" || machine.SessionExpiresAt != nil ||
		machine.CreatedAt.IsZero() || machine.UpdatedAt.IsZero() || machine.LastSeenAt == nil ||
		machine.OwnerUserID != myScyllaFixtureUser || !machine.SharedWithProject(f.intent.Stage.ProjectID) || oldSession {
		t.Fatalf("ordinary MySQL readers did not observe the exact dormant Runner identity: %+v", machine)
	}
	if len(tasks) != wantTasks {
		t.Fatalf("ordinary MySQL readers did not preserve all %d terminal Runner tasks", wantTasks)
	}
	for _, expected := range runs {
		active, err := store.ActiveRunnerTasksForRun(expected.ID)
		if err != nil || len(active) != 0 {
			t.Fatalf("ordinary MySQL read found active Runner work for settled Run %s: %v", expected.ID, err)
		}
		if !reverseRowsShellChain(expected.WorkflowSnapshot) {
			assertScyllaReturnFixtureRunHistory(t, store, expected)
		}
		if neverLeased {
			continue
		}
		if !slices.ContainsFunc(tasks, func(task domain.RunnerTask) bool {
			return task.Action == domain.RunnerTaskActionCleanupRun && task.RunID == expected.ID &&
				task.ExpectedWorkspaceIdentity == strings.Repeat("b", 64) &&
				task.Outputs != nil && task.Outputs.WorkspaceIdentity == task.ExpectedWorkspaceIdentity &&
				(task.WorkspaceCleanupGeneration == 0 || task.Outputs.WorkspaceCleanupWitness == f.recoveryFixture.witness())
		}) {
			t.Fatalf("ordinary MySQL reader lost the exact workspace cleanup task for Run %s", expected.ID)
		}
	}
	if plan.Version == executionstorage.ScyllaMySQLReverseNativeIssueFormat {
		assertScyllaReturnFixtureScopedArtifacts(t, store, runs)
	}

	wantClock := time.Date(2026, 12, 15, 1, 2, 3, 456789123, time.UTC)
	scriptID, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
	if reverseRowsShellChain(run.WorkflowSnapshot) {
		first := slices.IndexFunc(tasks, func(task domain.RunnerTask) bool { return task.NodeID == "shell" && task.RunID == run.ID })
		if first < 0 {
			t.Fatal("ordinary MySQL readers lost the first Shell chain task")
		}
		scriptID = tasks[first].ID
	}
	if reworked {
		second, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 2)
		nextTask, found := store.RunnerTask(second)
		firstTask, foundFirst := store.RunnerTask(scriptID)
		nextEvents := store.RunnerTaskEvents(second)
		if !found || !foundFirst || firstTask.ID != scriptID || firstTask.Attempt != 1 || firstTask.Action != "" ||
			nextTask.ID != second || nextTask.Attempt != 1 || nextTask.RunID != run.ID || nextTask.Action != domain.RunnerTaskActionReworkScript ||
			firstTask.Outputs == nil || firstTask.Outputs.FileBlobs["report.bin"].ID != reverseRowsBlobID(run.ID) || nextTask.Outputs == nil ||
			nextTask.Outputs.FileBlobs["report.bin"].ID != domain.RunnerOutputBlobID(second, "report.bin", 1) ||
			firstTask.Outputs.WorkspaceIdentity != nextTask.ExpectedWorkspaceIdentity ||
			nextTask.ExpectedWorkspaceIdentity != nextTask.Outputs.WorkspaceIdentity ||
			nextTask.Invocation == nil || nextTask.Invocation.HumanContext != reverseRowsReworkFeedback ||
			len(nextEvents) != 2 || nextEvents[0].Seq != 2 || nextEvents[1].Seq != 13 ||
			!nextEvents[0].Ts.Equal(wantClock.Add(3*time.Nanosecond)) || !nextEvents[1].Ts.Equal(wantClock.Add(4*time.Nanosecond)) {
			t.Fatal("ordinary MySQL reader lost a prior/rework task, its input proof, output blob, sparse cursor or exact time")
		}
		for _, task := range tasks {
			if task.Action == domain.RunnerTaskActionCleanupRun {
				cleanupEvents := store.RunnerTaskEvents(task.ID)
				if len(cleanupEvents) != 1 || cleanupEvents[0].Seq != 7 ||
					!cleanupEvents[0].Ts.Equal(wantClock.Add(7*time.Nanosecond)) {
					t.Fatal("ordinary MySQL reader lost cleanup-local sparse event history")
				}
			}
		}
		restored, found := store.RunState(run.ID)
		approval := restored.Nodes["review"]
		logs, logErr := store.QueryRunLogs(run.ID, "shell", 9, 0, true, false, 10)
		telemetry, telemetryErr := store.QueryRunTelemetry(run.ID, "shell", "", 9, 0, true, false, 10)
		if !found || restored.AdmissionState != scylladb.FixedAdmissionReleased || restored.WorkspaceCleanedAt.IsZero() ||
			approval == nil || approval.Approval == nil || approval.Approval.Attempt != 2 || len(restored.Artifacts) != 4 ||
			logErr != nil || logs.Sequence != 22 || len(logs.Logs) != 1 || logs.Logs[0].ID != second+"/2" ||
			logs.Logs[0].Context.Attempt != 2 || !logs.Logs[0].Timestamp.Equal(wantClock.Add(3*time.Nanosecond)) ||
			telemetryErr != nil || telemetry.Sequence != 22 || len(telemetry.Events) != 1 || telemetry.Events[0].ID != second+"/13" ||
			telemetry.Events[0].Context.Attempt != 2 || !telemetry.Events[0].Timestamp.Equal(wantClock.Add(4*time.Nanosecond)) {
			t.Fatalf("ordinary MySQL reads did not preserve the final gate, cleanup, quota or global rework cursor: %v %v", logErr, telemetryErr)
		}
	}
	store.Close()

	if neverLeased {
		mysqlExecFixture(t, candidate.admin, "UPDATE runner_tasks SET attempt=1 WHERE id=?", scriptID)
	} else {
		mysqlExecFixture(t, candidate.admin, "UPDATE runner_task_events SET data=CONCAT(data,' drift') WHERE task_id=? AND seq=3", scriptID)
	}
	if body, err := invoke(migrationScyllaReconciliationVerify, true); err == nil || len(body) != 0 || !strings.Contains(err.Error(), "immutable Runner history") {
		t.Fatalf("independent reconciliation verification accepted drift in the original durable Runner attempt: %v", err)
	}
	if neverLeased {
		mysqlExecFixture(t, candidate.admin, "UPDATE runner_tasks SET attempt=0 WHERE id=?", scriptID)
	} else {
		mysqlExecFixture(t, candidate.admin, "UPDATE runner_task_events SET data=LEFT(data,CHAR_LENGTH(data)-6) WHERE task_id=? AND seq=3", scriptID)
	}
	if verified, err := invoke(migrationScyllaReconciliationVerify, true); err != nil || !bytes.Equal(verified, written) {
		t.Fatalf("restoring fixture data did not restore exact proof: %v", err)
	}
}

func scyllaReverseFixtureFormatArgs(plan scylladb.ScyllaMySQLReversePlan, flags ...string) []string {
	if executionstorage.IsScyllaMySQLReverseReportFormat(plan.Version) {
		return append([]string{fmt.Sprintf("-%s=%d", scyllaReverseFormatFlag, plan.Version), "-" + scyllaReportHistoryFlag}, flags...)
	}
	if plan.Version == executionstorage.ScyllaMySQLReverseNativeIssueFormat {
		return append([]string{fmt.Sprintf("-%s=%d", scyllaReverseFormatFlag, plan.Version)}, flags...)
	}
	return flags
}

func (f mysqlScyllaHandoffFixture) scyllaReverseCandidateCommand(ctx context.Context, candidate reverseCandidateFixture,
	plan scylladb.ScyllaMySQLReversePlan, action string, sourceFree bool, extraArgs ...string,
) ([]byte, error) {
	ctx, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	stage := f.intent.Stage
	args := []string{"-db-driver=mysql", "-db-action=" + action, "-db-project=" + stage.ProjectID, "-db-migration-batch=" + stage.BatchID,
		"-db-migration-source-sha256=" + stage.SourceSHA256, "-" + scyllaSourceIdentityFlag + "=" + stage.SourceIdentitySHA256,
		"-" + scyllaCandidateIdentityFlag + "=" + stage.TargetIdentitySHA256, "-" + scyllaRuntimeRoleFlag + "=" + f.intent.RuntimeRole,
		"-" + scyllaVerifiedStageFlag + "=" + f.intent.VerifiedStageSHA256, "-" + scyllaAuthorizationFlag + "=" + plan.AuthorizationSHA256,
		"-" + scyllaReverseFenceFlag + "=" + plan.FenceSHA256, "-" + scyllaReverseKeyspaceFlag + "=" + plan.Keyspace,
		"-" + scyllaReverseTypedSHAFlag + "=" + plan.SourceSHA256, "-" + scyllaReverseArchiveSHAFlag + "=" + plan.NativeEvidenceSHA256,
		"-" + scyllaReverseCandidateUUIDFlag + "=" + candidate.binding.ServerUUID, "-" + scyllaReverseCandidateDBFlag + "=" + candidate.binding.Database,
		"-" + scyllaReverseCandidateWriterFlag + "=" + candidate.binding.WriterAccount, "-" + scyllaReverseCandidateReaderFlag + "=" + candidate.binding.ReaderAccount}
	cmd := exec.CommandContext(ctx, f.cli.binary, append(args, extraArgs...)...)
	cmd.Dir = f.cli.workdir
	cmd.Env = []string{reverseMySQLWriterEnv + "=" + candidate.writerDSN, reverseMySQLReaderEnv + "=" + candidate.readerDSN}
	if coverDir := os.Getenv("MANTIS_EXECUTION_TEST_SCYLLA_RECONCILIATION_COVER_DIR"); coverDir != "" {
		cmd.Env = append(cmd.Env, "GOCOVERDIR="+coverDir)
	}
	candidateAdminDSN := os.Getenv(scyllaReverseCandidateFixtureDSN)
	if action == migrationScyllaRunnerHistoryCatalog || action == migrationScyllaReconciliationInit {
		cmd.Env = append(cmd.Env, scyllaReverseMySQLCandidateAdminEnv+"="+candidateAdminDSN)
	}
	if !sourceFree {
		cmd.Env = append(cmd.Env, f.environment(f.cli.source)...)
	}
	raw, err := cmd.Output()
	var exit *exec.ExitError
	body := string(raw)
	if errors.As(err, &exit) {
		body += string(exit.Stderr)
	}
	secrets := append(append([]string{}, f.cli.secrets...), candidate.writerDSN, candidate.readerDSN)
	if candidateAdminDSN != "" {
		secrets = append(secrets, candidateAdminDSN)
	}
	if reverseHandoffFixtureRedactor(secrets).Replace(body) != body {
		return nil, errors.New("ScyllaDB reverse candidate exposed a fixture credential")
	}
	if err != nil {
		return raw, fmt.Errorf("ScyllaDB reverse candidate %s: %w: %s", action, err, body)
	}
	return raw, nil
}

func verifyCheckpointHistoryFixture(t *testing.T, candidate reverseCandidateFixture, intent executionstorage.ScyllaMySQLReverseCandidateIntent, verifiedStage string, run domain.Run, witness string, verify func() ([]byte, error), receipt []byte) {
	t.Helper()
	const history = executionstorage.ScyllaCheckpointHistory
	const chunks = executionstorage.ScyllaCheckpointChunks
	const pointer = executionstorage.ScyllaCheckpointCurrent
	var prior, current string
	for attempt := 1; attempt <= 2; attempt++ {
		var id, task, project, runner, identity, disposition, digest string
		var actor, owner, responsible, saved, decided, generation int64
		var pointed bool
		err := candidate.admin.QueryRowContext(t.Context(), `SELECT h.checkpoint_id,h.task_id,h.project_id,h.runner_id,h.workspace_identity,h.disposition,h.sha256,
   h.decision_user_id,h.runner_owner_id,h.responsible_user_id,h.saved_ms,h.decided_ms,h.generation,p.run_id IS NOT NULL FROM `+history+` h LEFT JOIN `+pointer+` p
   ON p.run_id=h.run_id AND p.node_attempt=h.node_attempt AND p.generation=h.generation AND p.checkpoint_id=h.checkpoint_id
   WHERE h.run_id=? AND h.node_attempt=?`, run.ID, attempt).Scan(&id, &task, &project, &runner, &identity, &disposition, &digest, &actor, &owner, &responsible, &saved, &decided, &generation, &pointed)
		expectedTask, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", attempt)
		body := reverseRowsCheckpointBody(t, attempt)
		if err != nil || id == "" || task != expectedTask || runner != run.ExecutionContext.ExecutionRunnerID || project != myScyllaFixtureProject ||
			actor != myScyllaFixtureUser || owner != myScyllaFixtureUser || responsible != myScyllaFixtureUser || saved <= 0 || decided < saved || generation != int64(attempt) ||
			digest != scyllaReverseReceiptDigest(body) || identity != strings.Repeat("b", 64) || pointed != (attempt == 2) || attempt == 1 && disposition != "rejected" || attempt == 2 && disposition != "approved" {
			t.Fatalf("unbound checkpoint attempt %d: %v", attempt, err)
		}
		if attempt == 1 {
			prior = id
		} else {
			current = id
		}
		for i := 0; i < 2; i++ {
			var b []byte
			var hash string
			if err := candidate.admin.QueryRowContext(t.Context(), "SELECT chunk_data,sha256 FROM "+chunks+" WHERE checkpoint_id=? AND chunk_index=? AND bucket=0", id, i).Scan(&b, &hash); err != nil || !bytes.Equal(b, body[i<<20:min(len(body), (i+1)<<20)]) || hash != scyllaReverseReceiptDigest(b) {
				t.Fatalf("attempt %d chunk %d changed: %v", attempt, i, err)
			}
		}
	}
	if current == prior {
		t.Fatal("two attempts share an archive")
	}
	for _, table := range []string{"run_workspace_checkpoints", "run_workspace_checkpoint_chunks"} {
		var n int
		if err := candidate.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil || n != 0 {
			t.Fatalf("ordinary workspace table %s must stay empty: %v", table, err)
		}
	}
	read := newCheckpointReadFixture(t, candidate, intent, verifiedStage, scyllaReverseReceiptDigest(receipt), run)
	read.restore(t, current, witness)
	expectDrift := func() {
		t.Helper()
		if body, err := verify(); err == nil || len(body) != 0 {
			t.Fatal("independent checkpoint readback accepted altered evidence")
		}
	}
	mysqlExecFixture(t, candidate.admin, "UPDATE "+pointer+" SET checkpoint_id=?,node_attempt=1,generation=1 WHERE run_id=?", prior, run.ID)
	expectDrift()
	read.refuse(t, read.scope, read.history)
	mysqlExecFixture(t, candidate.admin, "UPDATE "+pointer+" SET checkpoint_id=?,node_attempt=2,generation=2 WHERE run_id=?", current, run.ID)
	mysqlExecFixture(t, candidate.admin, "UPDATE "+chunks+" SET chunk_data=X'00' WHERE checkpoint_id=? AND chunk_index=1", prior)
	expectDrift()
	mysqlExecFixture(t, candidate.admin, "UPDATE "+chunks+" SET chunk_data=? WHERE checkpoint_id=? AND chunk_index=1", reverseRowsCheckpointBody(t, 1)[1<<20:], prior)
	mysqlExecFixture(t, candidate.admin, "UPDATE "+chunks+" SET chunk_data=X'00' WHERE checkpoint_id=? AND chunk_index=1", current)
	read.refuse(t, read.scope, read.history)
	mysqlExecFixture(t, candidate.admin, "UPDATE "+chunks+" SET chunk_data=? WHERE checkpoint_id=? AND chunk_index=1", reverseRowsCheckpointBody(t, 2)[1<<20:], current)
	mysqlExecFixture(t, candidate.admin, "UPDATE "+history+" SET runner_owner_id=runner_owner_id-1 WHERE checkpoint_id=?", current)
	expectDrift()
	read.refuse(t, read.scope, read.history)
	mysqlExecFixture(t, candidate.admin, "UPDATE "+history+" SET runner_owner_id=? WHERE checkpoint_id=?", myScyllaFixtureUser, current)
	const ledger = "execution_scylladb_checkpoint_schema"
	mysqlExecFixture(t, candidate.admin, "UPDATE "+ledger+" SET receipt=JSON_SET(receipt,'$.releaseSha256',?) WHERE slot=1", strings.Repeat("0", 64))
	expectDrift()
	mysqlExecFixture(t, candidate.admin, "UPDATE "+ledger+" SET receipt=JSON_SET(receipt,'$.releaseSha256',?) WHERE slot=1", scyllaReverseReceiptDigest([]byte(migrations.ExecutionMySQLScyllaCheckpointRelease)))
	if raw, err := verify(); err != nil || !bytes.Equal(raw, receipt) {
		t.Fatalf("restored SQL 060 evidence did not reproduce its exact receipt: %v", err)
	}
}
