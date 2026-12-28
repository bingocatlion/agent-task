// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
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
	relations := []string{"runs", "run_events", "runner_tasks", "runner_task_events", executionstorage.ScyllaMySQLFamilyReturnLineageTable}

	// The fixture has the legacy baseline shape. Install the optional Runner
	// history schema and the exact physical keys required by the family return.
	for _, release := range []string{migrations.ExecutionMySQLScyllaRunnerHistoryRelease, migrations.ExecutionMySQLScyllaFamilyReturnRowsRelease} {
		for _, ddl := range strings.Split(release, ";") {
			if strings.TrimSpace(ddl) != "" {
				f.exec(t, ddl)
			}
		}
	}
	f.exec(t, "ALTER TABLE run_dispatch_keys MODIFY created_at DATETIME(6) NOT NULL")
	f.exec(t, "ALTER TABLE run_artifacts DROP PRIMARY KEY, ADD PRIMARY KEY (run_id,id)")
	f.exec(t, "REVOKE INSERT ON "+stage+" FROM "+writer)
	f.exec(t, "GRANT INSERT ON "+journal+" TO "+writer)
	for _, relation := range relations {
		f.exec(t, "GRANT INSERT ON "+database+"."+relation+" TO "+writer)
	}
	f.exec(t, "INSERT INTO runs (id,status) VALUES ('unrelated-family-sentinel','succeeded')")
	evidence.Rows = scyllaFamilyMySQLFixtureRows(t)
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
	useWriter()
	for _, relation := range relations {
		table := database + "." + relation
		f.exec(t, "REVOKE INSERT ON "+table+" FROM "+writer)
		f.exec(t, "GRANT DELETE ON "+table+" TO "+writer)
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
	for _, relation := range relations {
		f.exec(t, "REVOKE DELETE ON "+database+"."+relation+" FROM "+writer)
	}
	f.exec(t, "REVOKE INSERT ON "+journal+" FROM "+writer)
	f.exec(t, "GRANT INSERT ON "+stage+" TO "+writer)
	t.Log("SCYLLA_FAMILY_MYSQL_ROWS verified atomic typed apply, independent readback, exact rollback and unrelated row preservation")
}

func scyllaFamilyMySQLFixtureRows(t *testing.T) []executionstorage.MySQLReverseStageRow {
	t.Helper()
	instant := time.Date(2026, 7, 1, 1, 2, 3, 123456000, time.UTC)
	root, child := "family-root-stage", "family-child-stage"
	run := func(id, parent string) (executionstorage.MySQLReverseStageRow, error) {
		return executionstorage.NewMySQLReverseStageRow("runs", map[string]any{
			"id": id, "kind": "workflow", "workflow_id": "family-flow", "status": "succeeded",
			"quota_bucket": "workflow", "quota_project_id": "family-return", "quota_parent_run_id": parent, "quota_exempt": parent != "",
			"admission_state": "", "queue_entered_at": nil, "revision": int64(1), "input": "", "human_context": "",
			"cancel_requested": false, "pause_requested": false, "sandbox_id": "", "repositories": nil, "repository": nil,
			"snapshot": nil, "execution_context": json.RawMessage(`{"projectId":"family-return"}`), "usage_json": nil,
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
	add(executionstorage.NewMySQLReverseStageRow("run_events", map[string]any{
		"run_id": root, "seq": int64(1), "event_id": "event-stage", "node_id": "", "type": "run.finished",
		"message": "settled", "payload": json.RawMessage(`{"status":"succeeded"}`), "ts": instant,
	}))
	add(executionstorage.NewScyllaMySQLRunnerHistoryRow("runner_tasks", map[string]any{
		"id": "family-runner-task", "runner_id": "family-runner", "provider": "script", "status": "success",
		"lease_owner": "", "lease_until": nil, "desired_state": "", "attempt": int64(1), "max_attempts": int64(1),
		"payload": json.RawMessage(`{"runId":"family-child-stage"}`), "created_at": instant, "updated_at": instant,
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
