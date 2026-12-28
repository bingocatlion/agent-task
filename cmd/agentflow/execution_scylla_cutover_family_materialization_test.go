// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"regexp"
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

func testScyllaFamilyMySQLMaterialization(t *testing.T, f reverseCandidateFixture, stage string,
	intent executionstorage.ScyllaMySQLFamilyReturnStageIntent, stageSHA string,
	evidence executionstorage.ScyllaMySQLFamilyReturnSourceEvidence,
) {
	t.Helper()
	const reader = "'reverse_e2e_reader'@'%'"
	const writer = "'reverse_e2e_writer'@'%'"
	database := quoteReverseCandidateFixtureName(f.binding.Database)
	journal := database + "." + executionstorage.ScyllaMySQLFamilyReturnRowsTable
	relations := []string{"runs", "run_dispatch_keys", "run_nodes", "run_events",
		"run_artifacts", "run_artifact_blobs", "run_artifact_blob_chunks",
		"runner_tasks", "runner_task_events", executionstorage.ScyllaMySQLFamilyReturnLineageTable}

	prepareScyllaFamilyMySQLMaterializationFixture(t, f)
	f.exec(t, "REVOKE INSERT ON "+stage+" FROM "+writer)
	f.exec(t, "GRANT INSERT ON "+journal+" TO "+writer)
	for _, relation := range relations {
		f.exec(t, "GRANT INSERT ON "+database+"."+relation+" TO "+writer)
	}
	if os.Getenv(scyllaPreservePredecessorFixtureEnv) == "1" {
		testScyllaFamilyProtectedMySQLMaterialization(t, f, intent, stage, stageSHA, relations, evidence)
		return
	}
	f.exec(t, "INSERT INTO runs (id,status) VALUES ('unrelated-family-sentinel','succeeded')")
	evidence.Rows = scyllaFamilyMySQLFixtureRows(t)
	evidence.DeletedRunIDs = []string{"discarded-family-run"}
	useWriter := func() {
		t.Helper()
		f.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
		f.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	}
	useReader := func() {
		t.Helper()
		f.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
		f.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	}
	execute := func(action executionstorage.ScyllaMySQLFamilyMaterializationAction, boundStage, appliedSHA string, recheckErr error) (
		executionstorage.ScyllaMySQLFamilyMaterializationReceipt, error,
	) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, f.admin)
		dsn := f.writerDSN
		if action == executionstorage.ScyllaMySQLFamilyVerify {
			dsn = f.readerDSN
		}
		db := openReverseCandidateFixture(t, dsn)
		defer db.Close()
		return executionstorage.ProcessScyllaMySQLFamilyMaterialization(t.Context(), db, intent, boundStage, appliedSHA, action,
			func(_ context.Context, use func(executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error {
				return use(evidence, func(context.Context) error { return recheckErr })
			})
	}
	count := func(want int, query string) {
		t.Helper()
		var got int
		if err := f.admin.QueryRowContext(t.Context(), query).Scan(&got); err != nil || got != want {
			t.Fatalf("typed family restore: expected %d rows, got %d: %v", want, got, err)
		}
	}
	useWriter()
	if _, err := execute(executionstorage.ScyllaMySQLFamilyApply, strings.Repeat("1", 64), "", nil); err == nil {
		t.Fatal("typed family restore accepted an unrelated archive stage pin")
	}
	f.exec(t, `INSERT INTO run_dispatch_keys (project_id,dispatch_key,fingerprint,run_id,created_at)
		VALUES ('family-return','cancelled-before-run','','',UTC_TIMESTAMP())`)
	if _, err := execute(executionstorage.ScyllaMySQLFamilyApply, stageSHA, "", nil); err == nil ||
		!strings.Contains(err.Error(), "run scope already contains data") {
		t.Fatalf("typed restore accepted an existing sealed dispatch key in the same project: %v", err)
	}
	f.exec(t, `UPDATE run_dispatch_keys SET project_id='another-project' WHERE project_id='family-return' AND dispatch_key='cancelled-before-run'`)
	f.exec(t, `INSERT INTO runs (id,status) VALUES ('discarded-family-run','succeeded')`)
	if _, err := execute(executionstorage.ScyllaMySQLFamilyApply, stageSHA, "", nil); err == nil ||
		!strings.Contains(err.Error(), "run scope already contains data") {
		t.Fatalf("typed restore accepted a live row for a deleted Run ID: %v", err)
	}
	f.exec(t, `DELETE FROM runs WHERE id='discarded-family-run'`)
	f.exec(t, "ALTER TABLE run_artifacts MODIFY id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL")
	if _, err := execute(executionstorage.ScyllaMySQLFamilyApply, stageSHA, "", nil); err == nil ||
		!strings.Contains(err.Error(), "target capacity insufficient for run_artifacts.id") {
		t.Fatalf("typed family restore did not identify the narrow artifact identity column: %v", err)
	}
	count(0, "SELECT COUNT(*) FROM "+journal)
	count(1, "SELECT COUNT(*) FROM runs")
	f.exec(t, "ALTER TABLE run_artifacts MODIFY id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL")
	lateRefusal := errors.New("fixture stops typed family restore commit")
	if _, err := execute(executionstorage.ScyllaMySQLFamilyApply, stageSHA, "", lateRefusal); !errors.Is(err, lateRefusal) {
		t.Fatalf("late source failure did not roll back typed family restore: %v", err)
	}
	count(0, "SELECT COUNT(*) FROM "+journal)
	count(1, "SELECT COUNT(*) FROM runs")
	applied, err := execute(executionstorage.ScyllaMySQLFamilyApply, stageSHA, "", nil)
	if err != nil || applied.Rows != len(evidence.Rows) || applied.StageSHA256 != stageSHA ||
		applied.ReleaseSHA256 != scyllaReverseReceiptDigest([]byte(migrations.ExecutionMySQLScyllaFamilyReturnRowsRelease)) ||
		applied.AppliedAt.IsZero() || !applied.RolledBackAt.IsZero() {
		t.Fatalf("typed family restore did not commit exact business rows: %v", err)
	}
	count(3, "SELECT COUNT(*) FROM runs")
	count(1, "SELECT COUNT(*) FROM run_events WHERE run_id='family-root-stage' AND seq=1")
	count(1, "SELECT COUNT(*) FROM runner_tasks WHERE JSON_UNQUOTE(JSON_EXTRACT(payload, '$.runId'))='family-child-stage'")
	count(1, "SELECT COUNT(*) FROM runner_task_events WHERE task_id='family-runner-task' AND ts_exact_utc='2026-07-01T01:02:03.123456789Z'")
	count(1, "SELECT COUNT(*) FROM "+executionstorage.ScyllaMySQLFamilyReturnLineageTable+" WHERE sealed=1")
	if replay, err := execute(executionstorage.ScyllaMySQLFamilyApply, stageSHA, "", nil); err != nil || replay != applied {
		t.Fatalf("typed family restore replay changed the receipt: %v", err)
	}
	raw, err := json.Marshal(applied)
	if err != nil {
		t.Fatal(err)
	}
	appliedSHA := scyllaReverseReceiptDigest(append(raw, '\n'))
	useReader()
	if checked, err := execute(executionstorage.ScyllaMySQLFamilyVerify, stageSHA, appliedSHA, nil); err != nil || checked != applied {
		t.Fatalf("independent MySQL reader did not reproduce typed family restore: %v", err)
	}
	checkRepo := func() (repo.MySQLScyllaFamilyReadback, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, f.admin)
		db := openReverseCandidateFixture(t, f.readerDSN)
		defer db.Close()
		var proof repo.MySQLScyllaFamilyReadback
		err := executionstorage.WithVerifiedScyllaMySQLFamilyMaterialization(t.Context(), db, intent, stageSHA, appliedSHA,
			func(_ context.Context, use func(executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error {
				return use(evidence, func(context.Context) error { return nil })
			},
			func(ctx context.Context, tx *sql.Tx, applied executionstorage.ScyllaMySQLFamilyMaterializationReceipt, rows []executionstorage.MySQLReverseStageRow) error {
				var err error
				proof, err = repo.ReadMySQLScyllaFamily(ctx, tx, applied, rows)
				return err
			})
		return proof, err
	}
	view, err := checkRepo()
	if err != nil || view.Runs != 2 || view.Dispatches != 3 || view.SealedDispatches != 1 || view.DeletedDispatches != 1 ||
		view.Artifacts != 1 || view.RunnerTasks != 2 || view.RunnerEvents != 1 ||
		view.Lineage != 2 || view.UnpublishedAttempts != 1 || view.MaterializationRowsSHA256 != applied.RowsSHA256 {
		t.Fatalf("typed family restore repository readback failed: %v", err)
	}
	retainedSource := func(history []executionstorage.MySQLReverseStageRow, failure error) executionstorage.ScyllaMySQLFamilyReturnSource {
		return func(_ context.Context, use func(executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error {
			input := evidence
			input.ReadRetainedHistory = func(context.Context) (executionstorage.ScyllaMySQLRetainedExecutionHistory, error) {
				return executionstorage.ScyllaMySQLRetainedExecutionHistory{
					Audit: executionstorage.ScyllaMySQLPostWriteAudit{AuditSHA256: strings.Repeat("a", 64),
						Binding: executionstorage.ScyllaMySQLReturnBinding{CandidateServerUUID: evidence.ReturnedServerUUID}}, Rows: history,
				}, nil
			}
			return use(input, func(context.Context) error { return failure })
		}
	}
	checkRetained := func(history []executionstorage.MySQLReverseStageRow) (executionstorage.ScyllaMySQLRetainedExecutionHistoryReceipt, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, f.admin)
		db := openReverseCandidateFixture(t, f.readerDSN)
		defer db.Close()
		return executionstorage.VerifyScyllaMySQLRetainedExecutionHistory(t.Context(), db, intent, stageSHA, appliedSHA, retainedSource(history, nil))
	}
	if _, err := checkRetained(nil); err == nil {
		t.Fatal("retained history verification accepted unreviewed execution rows on the target")
	}
	oldRun := evidence.Rows[0]
	oldRun.Values = slices.Clone(oldRun.Values)
	oldRun.Values[slices.Index(oldRun.Columns, "id")] = "unrelated-family-sentinel"
	priorScope, err := json.Marshal(domain.TelemetryContext{RunID: "unrelated-family-sentinel", ProjectID: "family-return"})
	if err != nil {
		t.Fatal(err)
	}
	oldRun.Values[slices.Index(oldRun.Columns, "execution_context")] = json.RawMessage(priorScope)
	columns := make([]string, len(oldRun.Columns))
	for i, column := range oldRun.Columns {
		columns[i] = quoteReverseCandidateFixtureName(column)
	}
	f.exec(t, "DELETE FROM runs WHERE id='unrelated-family-sentinel'")
	mysqlExecFixture(t, f.admin, "INSERT INTO runs ("+strings.Join(columns, ",")+") VALUES ("+
		strings.Repeat("?,", len(columns)-1)+"?)", oldRun.Values...)
	oldClock := time.Date(2026, 7, 1, 1, 2, 3, 123456000, time.UTC)
	mysqlExecFixture(t, f.admin, "UPDATE run_dispatch_keys SET created_at=? WHERE project_id='another-project' AND dispatch_key='cancelled-before-run'", oldClock)
	oldDispatch, err := executionstorage.NewMySQLReverseStageRow("run_dispatch_keys", map[string]any{
		"project_id": "another-project", "dispatch_key": "cancelled-before-run", "run_id": "", "fingerprint": "", "created_at": oldClock,
	})
	if err != nil {
		t.Fatal(err)
	}
	retained := []executionstorage.MySQLReverseStageRow{oldRun, oldDispatch}
	baseline, err := checkRetained(retained)
	if err != nil || baseline.PredecessorRows["runs"] != 1 || baseline.TargetRows["runs"] != 3 || baseline.TargetRows["run_dispatch_keys"] != 4 {
		t.Fatalf("could not verify retained executions alongside the applied rows: %v", err)
	}
	f.exec(t, "UPDATE runs SET input='changed history' WHERE id='unrelated-family-sentinel'")
	if _, err := checkRetained(retained); err == nil || !strings.Contains(err.Error(), "retained predecessor") {
		t.Fatalf("target accepted a changed retained Run: %v", err)
	}
	f.exec(t, "UPDATE runs SET input='' WHERE id='unrelated-family-sentinel'")
	if replay, err := checkRetained(retained); err != nil || replay.TargetRowsSHA256 != baseline.TargetRowsSHA256 {
		t.Fatalf("retained history verification changed on exact replay: %v", err)
	}
	var checkRuntime func()
	if os.Getenv(scyllaFamilyRuntimeAuthorityFixtureEnv) == "1" {
		f.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
		checkRuntime = testScyllaFamilyRuntimeAuthority(t, f, intent, stageSHA, appliedSHA, baseline, retainedSource(retained, nil), retainedSource(retained, lateRefusal), lateRefusal)
	}
	useWriter()
	for _, relation := range relations {
		table := database + "." + relation
		f.exec(t, "REVOKE INSERT ON "+table+" FROM "+writer)
		f.exec(t, "GRANT DELETE ON "+table+" TO "+writer)
	}
	if os.Getenv(scyllaFamilyRuntimeAuthorityFixtureEnv) == "1" {
		if _, err := execute(executionstorage.ScyllaMySQLFamilyRollback, stageSHA, appliedSHA, nil); err == nil || !strings.Contains(err.Error(), "closed by its runtime authority") {
			t.Fatalf("typed family rollback accepted a runtime authorization: %v", err)
		}
		count(3, "SELECT COUNT(*) FROM runs")
		count(2, "SELECT COUNT(*) FROM "+journal)
		f.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
		t.Log("SCYLLA_FAMILY_MYSQL_RUNTIME_AUTHORITY verified grant audit, late source refusal, exact replay and rollback exclusion")
		checkRuntime()
		return
	}
	f.exec(t, "UPDATE run_events SET message='unapproved' WHERE run_id='family-root-stage'")
	if _, err := execute(executionstorage.ScyllaMySQLFamilyRollback, stageSHA, appliedSHA, nil); err == nil {
		t.Fatal("typed family rollback accepted changed business rows")
	}
	count(3, "SELECT COUNT(*) FROM runs")
	f.exec(t, "UPDATE run_events SET message='settled' WHERE run_id='family-root-stage'")
	if _, err := execute(executionstorage.ScyllaMySQLFamilyRollback, stageSHA, appliedSHA, lateRefusal); !errors.Is(err, lateRefusal) {
		t.Fatalf("late source failure did not restore deleted rows: %v", err)
	}
	count(3, "SELECT COUNT(*) FROM runs")
	count(1, "SELECT COUNT(*) FROM "+journal)
	rolledBack, err := execute(executionstorage.ScyllaMySQLFamilyRollback, stageSHA, appliedSHA, nil)
	if err != nil || rolledBack.RolledBackAt.IsZero() || rolledBack.RowsSHA256 != applied.RowsSHA256 {
		t.Fatalf("typed family rollback did not retain the original row digest: %v", err)
	}
	count(1, "SELECT COUNT(*) FROM runs WHERE id='unrelated-family-sentinel'")
	count(1, "SELECT COUNT(*) FROM runs")
	count(1, "SELECT COUNT(*) FROM run_dispatch_keys WHERE dispatch_key='cancelled-before-run' AND project_id='another-project'")
	count(0, "SELECT COUNT(*) FROM run_dispatch_keys WHERE dispatch_key='cancelled-before-run' AND project_id='family-return'")
	count(0, "SELECT COUNT(*) FROM run_dispatch_keys WHERE run_id='discarded-family-run'")
	count(0, "SELECT COUNT(*) FROM runner_tasks")
	count(0, "SELECT COUNT(*) FROM "+executionstorage.ScyllaMySQLFamilyReturnLineageTable)
	count(2, "SELECT COUNT(*) FROM "+journal)
	if replay, err := execute(executionstorage.ScyllaMySQLFamilyRollback, stageSHA, appliedSHA, nil); err != nil || replay != rolledBack {
		t.Fatalf("typed family rollback replay changed the receipt: %v", err)
	}
	useReader()
	if checked, err := execute(executionstorage.ScyllaMySQLFamilyVerify, stageSHA, appliedSHA, nil); err != nil || checked != rolledBack {
		t.Fatalf("independent MySQL reader did not reproduce typed family rollback: %v", err)
	}
	if _, err := checkRepo(); err == nil {
		t.Fatal("typed family rollback remained eligible for repository readback")
	}
	for _, relation := range relations {
		f.exec(t, "REVOKE DELETE ON "+database+"."+relation+" FROM "+writer)
	}
	f.exec(t, "REVOKE INSERT ON "+journal+" FROM "+writer)
	f.exec(t, "GRANT INSERT ON "+stage+" TO "+writer)
	t.Log("SCYLLA_FAMILY_MYSQL_ROWS verified atomic typed apply, independent readback, exact rollback and unrelated row preservation")
}

func prepareScyllaFamilyMySQLMaterializationFixture(t *testing.T, f reverseCandidateFixture) {
	t.Helper()
	// Reuse the release DDL. The legacy SQL catalog cannot hold the native
	// artifact identifiers without the audited 053 widening.
	for _, release := range []string{
		migrations.ExecutionMySQLScyllaReverseRelease,
		migrations.ExecutionMySQLScyllaRunnerHistoryRelease,
		migrations.ExecutionMySQLScyllaNativeIssueReverseRelease,
		migrations.ExecutionMySQLScyllaFamilyReturnRowsRelease,
	} {
		for _, ddl := range strings.Split(release, ";") {
			if strings.TrimSpace(ddl) != "" {
				f.exec(t, ddl)
			}
		}
	}
}

func scyllaFamilyMySQLFixtureRows(t *testing.T) []executionstorage.MySQLReverseStageRow {
	t.Helper()
	instant := time.Date(2026, 7, 1, 1, 2, 3, 123456000, time.UTC)
	root, child := "family-root-stage", "family-child-stage"
	run := func(id, parent string) (executionstorage.MySQLReverseStageRow, error) {
		scope := domain.TelemetryContext{RunID: id, ParentRunID: parent, ProjectID: "family-return"}
		if parent != "" {
			scope.ParentNodeID, scope.WorkspaceRunID = "child", root
		}
		payload, err := json.Marshal(scope)
		if err != nil {
			return executionstorage.MySQLReverseStageRow{}, err
		}
		return executionstorage.NewMySQLReverseStageRow("runs", map[string]any{
			"id": id, "kind": "workflow", "workflow_id": "family-flow", "status": "succeeded",
			"quota_bucket": "workflow", "quota_project_id": "family-return", "quota_parent_run_id": parent, "quota_exempt": parent != "",
			"admission_state": "", "queue_entered_at": nil, "revision": int64(1), "input": "", "human_context": "",
			"cancel_requested": false, "pause_requested": false, "sandbox_id": "", "repositories": nil, "repository": nil,
			"snapshot": nil, "execution_context": json.RawMessage(payload), "usage_json": nil,
			"tool_calls": int64(0), "telemetry_sequence": int64(0), "log_sequence": int64(0), "owner_instance_id": "",
			"lease_until": nil, "execution_generation": int64(1), "workspace_host": "", "workspace_root": "",
			"workspace_editor_id": int64(0), "workspace_edit_until": nil, "workspace_cleaned_at": nil,
			"workspace_cleanup_not_before": nil, "created_at": instant, "updated_at": instant,
		})
	}
	var rows []executionstorage.MySQLReverseStageRow
	add := func(row executionstorage.MySQLReverseStageRow, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	add(run(root, ""))
	add(run(child, root))
	add(executionstorage.NewMySQLReverseStageRow("run_dispatch_keys", map[string]any{
		"project_id": "family-return", "dispatch_key": "family-original-dispatch", "run_id": root,
		"fingerprint": strings.Repeat("d", 64), "created_at": instant,
	}))
	add(executionstorage.NewMySQLReverseStageRow("run_dispatch_keys", map[string]any{
		"project_id": "family-return", "dispatch_key": "cancelled-before-run", "run_id": "",
		"fingerprint": "", "created_at": instant,
	}))
	add(executionstorage.NewMySQLReverseStageRow("run_dispatch_keys", map[string]any{
		"project_id": "family-return", "dispatch_key": "deleted-after-settlement", "run_id": "discarded-family-run",
		"fingerprint": strings.Repeat("e", 64), "created_at": instant,
	}))
	node, err := json.Marshal(domain.NodeRun{NodeID: "child", Status: "succeeded", Attempt: 2, ChildRunID: child,
		Approval: &domain.NodeApproval{UserID: 71001, Login: "return-owner", Attempt: 2}})
	if err != nil {
		t.Fatal(err)
	}
	add(executionstorage.NewMySQLReverseStageRow("run_nodes", map[string]any{
		"run_id": root, "node_id": "child", "status": "succeeded", "attempt": int64(2), "payload": json.RawMessage(node),
	}))
	event, err := json.Marshal(domain.RunEvent{ID: "event-stage", RunID: root, Type: "run.finished", Message: "settled", Timestamp: instant})
	if err != nil {
		t.Fatal(err)
	}
	add(executionstorage.NewMySQLReverseStageRow("run_events", map[string]any{
		"run_id": root, "seq": int64(1), "event_id": "event-stage", "node_id": "", "type": "run.finished",
		"message": "settled", "payload": json.RawMessage(event), "ts": instant,
	}))
	body := []byte{'x', 0, 0xff, 'z'}
	blobID := domain.RunnerOutputBlobID("family-runner-task", "report.bin", 1)
	sha := scyllaReverseReceiptDigest(body)
	add(executionstorage.NewMySQLReverseStageRow("run_artifact_blobs", map[string]any{
		"run_id": root, "id": blobID, "size": int64(len(body)), "digest": sha,
	}))
	add(executionstorage.NewMySQLReverseStageRow("run_artifact_blob_chunks", map[string]any{
		"run_id": root, "blob_id": blobID, "sequence": int64(0), "data": body,
	}))
	add(executionstorage.NewMySQLReverseStageRow("run_artifacts", map[string]any{
		"run_id": root, "id": "artifact-sc-" + blobID, "node_id": "child", "attempt": int64(2),
		"name": "report.bin", "path": "report.bin", "media_type": "application/octet-stream", "size_bytes": int64(len(body)),
		"sha256": sha, "repository_dir": "", "content": "", "blob_id": blobID, "created_at": instant,
	}))
	add(executionstorage.NewScyllaMySQLRunnerHistoryRow("runner_tasks", map[string]any{
		"id": "family-runner-task", "runner_id": "family-runner", "provider": "script", "status": "success",
		"lease_owner": "", "lease_until": nil, "desired_state": "", "attempt": int64(1), "max_attempts": int64(1),
		"payload": json.RawMessage(`{"runId":"family-child-stage"}`), "created_at": instant, "updated_at": instant,
	}))
	add(executionstorage.NewScyllaMySQLRunnerHistoryRow("runner_tasks", map[string]any{
		"id": "discarded-runner-task", "runner_id": "family-runner", "provider": "script", "status": "success",
		"lease_owner": "", "lease_until": nil, "desired_state": "", "attempt": int64(1), "max_attempts": int64(1),
		"payload": json.RawMessage(`{"runId":"discarded-family-run"}`), "created_at": instant, "updated_at": instant,
	}))
	add(executionstorage.NewScyllaMySQLRunnerHistoryRow("runner_task_events", map[string]any{
		"task_id": "family-runner-task", "seq": int64(1), "type": "finished", "data": "{}",
		"ts": instant, "ts_exact_utc": "2026-07-01T01:02:03.123456789Z",
	}))
	lineage := func(id string, attempt int64, sealed bool) (executionstorage.MySQLReverseStageRow, error) {
		return executionstorage.NewScyllaMySQLFamilyLineageRow(map[string]any{
			"child_run_id": id, "root_run_id": root, "parent_run_id": root, "node_id": "child",
			"project_id": "family-return", "workflow_id": "family-flow", "attempt": attempt,
			"operation_id": "9a7fa386-dc7d-45ba-b56d-01a00c4d02e8", "workflow_generation": int64(2),
			"workflow_fingerprint": strings.Repeat("c", 64), "sealed": sealed, "current_attachment": !sealed,
		})
	}
	add(lineage(child, 2, false))
	add(lineage("unpublished-family-child", 1, true))
	return rows
}

func testScyllaCutoverFamilyMaterializationCommands(t *testing.T, target reverseCandidateFixture, command func(string, string, string) *exec.Cmd,
	stage, stageSHA string, projection scylladb.MySQLScyllaCutoverFamilyProjectionReceipt, predecessorDSN, historicalRunID string,
	startRuntime func(stageSHA, appliedSHA, historySHA string),
) {
	t.Helper()
	const reader = "'reverse_e2e_reader'@'%'"
	const writer = "'reverse_e2e_writer'@'%'"
	database := quoteReverseCandidateFixtureName(target.binding.Database)
	journal := database + "." + executionstorage.ScyllaMySQLFamilyReturnRowsTable
	lineage := executionstorage.ScyllaMySQLFamilyReturnLineageTable
	tables := []string{"runs", "run_dispatch_keys", "run_nodes", "run_events", "run_logs", "run_telemetry",
		"run_artifacts", "run_artifact_blobs", "run_artifact_blob_chunks", "runner_tasks", "runner_task_events", lineage}
	prepareScyllaFamilyMySQLMaterializationFixture(t, target)
	target.exec(t, "REVOKE INSERT ON "+stage+" FROM "+writer)
	target.exec(t, "GRANT INSERT ON "+journal+" TO "+writer)
	for _, table := range tables {
		target.exec(t, "GRANT INSERT ON "+database+"."+table+" TO "+writer)
	}
	useWriter := func() {
		t.Helper()
		target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
		target.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	}
	useReader := func() {
		t.Helper()
		target.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
		target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	}
	run := func(action, appliedSHA string) []byte {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, target.admin)
		raw, err := command(action, stageSHA, appliedSHA).CombinedOutput()
		if err != nil {
			safe := regexp.MustCompile(`MySQL reverse candidate operation failed \(error [0-9]+\)|MySQL family materialization target capacity insufficient for [a-z_]+\.[a-z_]+|MySQL predecessor and projection disagree on [a-z_]+\.[a-z_]+`)
			if reason := safe.Find(raw); len(reason) != 0 {
				t.Fatalf("typed family restore command %s refused: %s", action, reason)
			}
			for _, reason := range []string{
				"MySQL predecessor has a live Run row for a deleted dispatch",
				"MySQL target does not match the retained predecessor and materialized execution history",
				"MySQL family materialization differs", "MySQL reverse candidate account has privileges",
				"MySQL reverse relation", "MySQL reverse column", "MySQL family run scope already contains data",
				"MySQL reverse candidate database operation failed", "source fence differs",
				"run graph: MySQL family repository readback", "child lineage: MySQL family repository readback",
				"Runner history: MySQL family repository readback", "MySQL family repository readback",
			} {
				if bytes.Contains(raw, []byte(reason)) {
					t.Fatalf("typed family restore command %s refused: %s", action, reason)
				}
			}
			t.Fatalf("typed family restore command %s failed: %T", action, err)
		}
		return raw
	}
	count := func(table string) int {
		t.Helper()
		var got int
		if err := target.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&got); err != nil {
			t.Fatalf("typed family restore cannot count %s: %T", table, err)
		}
		return got
	}
	var retained map[string]int
	protected := os.Getenv(scyllaPreservePredecessorFixtureEnv) == "1"
	if protected {
		retained = restoreScyllaPredecessorFixture(t, target, predecessorDSN, historicalRunID)
	}
	useWriter()
	applied := run(applyScyllaCutoverFamilyRows, "")
	var proof executionstorage.ScyllaMySQLFamilyMaterializationReceipt
	if err := json.Unmarshal(applied, &proof); err != nil || proof.AppliedAt.IsZero() || !proof.RolledBackAt.IsZero() ||
		proof.StageSHA256 != stageSHA || proof.ProjectionSHA256 == "" || len(proof.RowsSHA256) != 64 || protected != (len(proof.PredecessorSHA256) == 64) {
		t.Fatal("typed family restore omitted the exact source and SQL stage pins")
	}
	total := 0
	for _, table := range tables {
		got := count(table)
		total += got
		if protected && retained[table] != 0 {
			if got < retained[table] {
				t.Fatalf("typed family restore lost predecessor rows in %s", table)
			}
			continue
		}
		switch table {
		case lineage:
			if got < 1 {
				t.Fatal("typed family restore lost the original child lineage")
			}
		case "runner_tasks", "runner_task_events":
			if got != projection.RunnerRelations[table] {
				t.Fatalf("typed family restore lost original %s rows: %d", table, got)
			}
		default:
			if got != projection.Relations[table] {
				t.Fatalf("typed family restore lost original %s rows: %d", table, got)
			}
		}
	}
	if !protected && proof.Rows != total {
		t.Fatal("typed family restore omitted business rows from its audit")
	}
	pin := scyllaReverseReceiptDigest(applied)
	useReader()
	if read := run(verifyScyllaCutoverFamilyRows, pin); !bytes.Equal(read, applied) {
		t.Fatal("typed family restore changed after independent readback")
	}
	viewBytes := run(readScyllaCutoverFamilyMySQLRepo, pin)
	var view repo.MySQLScyllaFamilyReadback
	if err := json.Unmarshal(viewBytes, &view); err != nil || view.Runs != projection.Relations["runs"] ||
		view.Dispatches != projection.Relations["run_dispatch_keys"] || view.Artifacts != projection.Relations["run_artifacts"] ||
		view.RunnerTasks != projection.RunnerRelations["runner_tasks"] || view.RunnerEvents != projection.RunnerRelations["runner_task_events"] ||
		view.Lineage != count(lineage) || view.MaterializationRowsSHA256 != proof.RowsSHA256 || len(view.RepositoryRowsSHA256) != 64 {
		t.Fatal("typed family restore did not preserve the ordinary execution repository view")
	}
	if replay := run(readScyllaCutoverFamilyMySQLRepo, pin); !bytes.Equal(replay, viewBytes) {
		t.Fatal("typed family restore repository view changed on replay")
	}
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLA_RETENTION_PROOF") == "1" {
		retained = testScyllaCutoverRetainedHistoryCommands(t, target, predecessorDSN, historicalRunID, command, stageSHA, pin, run, retained)
	}
	t.Log("RECOMMISSION_CUTOVER_FAMILY_MYSQL_REPOSITORY verified ordinary dispatch replay, child lineage, approvals, Runner history and artifacts")
	if startRuntime != nil {
		if !protected || retained == nil {
			t.Fatal("combined runtime fixture requires the protected predecessor and restored projection")
		}
		historySHA := scyllaReverseReceiptDigest(run(verifyScyllaCutoverRetainedHistory, pin))
		target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
		startRuntime(stageSHA, pin, historySHA)
		return
	}
	useWriter()
	for _, table := range tables {
		target.exec(t, "REVOKE INSERT ON "+database+"."+table+" FROM "+writer)
		target.exec(t, "GRANT DELETE ON "+database+"."+table+" TO "+writer)
	}
	rolledBack := run(rollbackScyllaCutoverFamilyRows, pin)
	var rollback executionstorage.ScyllaMySQLFamilyMaterializationReceipt
	if err := json.Unmarshal(rolledBack, &rollback); err != nil || rollback.RolledBackAt.IsZero() {
		t.Fatal("typed family rollback omitted its durable receipt")
	}
	rollback.RolledBackAt = time.Time{}
	if rollback != proof {
		t.Fatal("typed family rollback changed the original apply receipt")
	}
	for _, table := range tables {
		if count(table) != retained[table] {
			t.Fatalf("typed family rollback changed predecessor row count in %s", table)
		}
		target.exec(t, "REVOKE DELETE ON "+database+"."+table+" FROM "+writer)
	}
	target.exec(t, "REVOKE INSERT ON "+journal+" FROM "+writer)
	target.exec(t, "GRANT INSERT ON "+stage+" TO "+writer)
	useReader()
	if read := run(verifyScyllaCutoverFamilyRows, pin); !bytes.Equal(read, rolledBack) {
		t.Fatal("typed family rollback changed after independent readback")
	}
	if retained != nil {
		var runID string
		if err := target.admin.QueryRowContext(t.Context(), "SELECT id FROM runs WHERE id=?", myScyllaFixtureRun).Scan(&runID); err != nil || runID != myScyllaFixtureRun {
			t.Fatal("combined MySQL rollback lost the predecessor Run identity")
		}
	}
	if protected {
		t.Log("RECOMMISSION_CUTOVER_EXECUTION_PROTECTED_ROLLBACK verified original MySQL rows remain after removing newly materialized rows")
	}
	t.Log("RECOMMISSION_CUTOVER_FAMILY_MYSQL_ROWS verified exact physical MySQL family rows and rollback from sealed ScyllaDB archive")
}
