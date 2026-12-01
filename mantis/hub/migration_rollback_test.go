package hub

import (
	"encoding/json"
	"strings"
	"testing"
)

// An error in a later SQL file must leave both schema and audit metadata at their previous version.
func TestMigrationFailureRollsBackSchemaAndReceipts(t *testing.T) {
	ctx := t.Context()
	store, err := Open(t.TempDir()+"/hub.sqlite", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, legacy := range scripts[:historyVersion-1] {
		if _, err := store.db.ExecContext(ctx, legacy.sql); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.db.ExecContext(ctx, "INSERT INTO projects(id) VALUES('kept')"); err != nil {
		t.Fatal(err)
	}
	const badSQL = "CREATE TABLE must_rollback (id INT); INSERT INTO missing_table VALUES(1);"
	const badName = "invalid_test_migration.sql"
	plan := append(scripts, migrationScript{badName, badSQL, hash(badSQL)})
	if _, err := store.applyMigrations(ctx, plan); err == nil || !strings.Contains(err.Error(), badName) {
		t.Fatalf("expected a failed migration, got %v", err)
	}
	var version, partial, kept int
	if err := store.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema WHERE name IN ('must_rollback','schema_migrations')").Scan(&partial); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, "SELECT count(*) FROM projects WHERE id='kept'").Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if version != historyVersion-1 || partial != 0 || kept != 1 {
		t.Fatalf("rollback version=%d partial objects=%d retained projects=%d", version, partial, kept)
	}
	status, err := store.Migrate(ctx)
	if err != nil || status.Version != len(scripts) || len(status.History) != len(scripts) {
		t.Fatalf("could not upgrade after rollback: %+v, %v", status, err)
	}
}

func TestMigration_PreservesApprovedTaskAndRun_WhenAddingReviewReceipts(t *testing.T) {
	ctx := t.Context()
	store, err := Open(t.TempDir()+"/hub.sqlite", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.applyMigrations(ctx, scripts[:3]); err != nil {
		t.Fatal(err)
	}
	const key = "owner-key-for-review-migration-test"
	const existingToken = "agent-existing-schema-fixture-token"
	const taskID = "existing-task"
	const agentID = "existing-agent"
	owner, err := store.Authenticate(ctx, key, key)
	if err != nil {
		t.Fatal(err)
	}
	dispatch := DispatchInput{
		ClaimInput: ClaimInput{Project: "keep"}, RequestID: "old-dispatch",
		BaseURL: "https://example.test", PlatformProject: "platform", WorkflowID: "workflow",
	}
	input, err := json.Marshal(dispatch)
	if err != nil {
		t.Fatal(err)
	}
	// Seed the historical database using only columns that existed in schema 3.
	statements := []struct {
		sql  string
		args []any
	}{
		{sql: "INSERT INTO projects(id) VALUES('keep')"},
		{sql: "INSERT INTO agents (id,project,name,token_hash,expires) VALUES (?,'keep','Existing Agent',?,?)",
			args: []any{agentID, hash(existingToken), store.now().Add(tokenLifetime).UnixMilli()}},
		{sql: `INSERT INTO tasks(id,project,change_key,spec_key,title,fingerprint,position,status,attempt,submitted_by)
			VALUES(?,'keep','prior-version','first','Retain this accepted task',?,0,'done',1,?)`,
			args: []any{taskID, strings.Repeat("a", 64), agentID}},
		{sql: `INSERT INTO task_notes(task_id,author,kind,body,created) VALUES
			(?,?,'runner_result','Run succeeded',1),(?,?,'review_approve','Accepted',2)`,
			args: []any{taskID, agentID, taskID, owner.ID}},
		{sql: `INSERT INTO dispatches(project,request_id,fingerprint,task_id,attempt,agent_id,status,run_id)
			VALUES('keep','old-dispatch',?,?,1,?,'succeeded','existing-run')`,
			args: []any{hash(string(input)), taskID, agentID}},
	}
	for _, statement := range statements {
		if _, err := store.db.ExecContext(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}

	report, err := store.Migrate(ctx)

	if err != nil || report.Version != len(scripts) || len(report.History) != len(scripts) {
		t.Fatalf("upgrade did not record the current schema: %+v, %v", report, err)
	}
	retainedAgent, err := store.Authenticate(ctx, existingToken, key)
	if err != nil || retainedAgent.ID != agentID {
		t.Fatalf("existing Agent credential did not survive: %v", err)
	}
	task, err := store.GetTask(ctx, owner, "keep", taskID)
	if err != nil || task.Status != "done" || len(task.Notes) != 2 || task.Notes[1].Kind != "review_approve" {
		t.Fatalf("existing approved task did not survive: %+v, %v", task, err)
	}
	saved, err := store.ReserveDispatch(ctx, retainedAgent, dispatch)
	if err != nil || saved == nil || saved.RunID != "existing-run" || saved.Start {
		t.Fatalf("existing run association did not survive: %+v, %v", saved, err)
	}
}

func TestMigration_RefusesFutureVersion_WhenDatabaseIsNewer(t *testing.T) {
	ctx := t.Context()
	store, err := Open(t.TempDir()+"/hub.sqlite", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, "PRAGMA user_version=999"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Migrate(ctx); err == nil || !strings.Contains(err.Error(), "unsupported Hub schema version 999") {
		t.Fatalf("newer schema did not fail with the version diagnostic: %v", err)
	}
	var version int
	if err := store.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 999 {
		t.Fatalf("refusing future schema changed version to %d", version)
	}
}
