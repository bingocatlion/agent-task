package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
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
	for _, legacy := range scripts[:sqlite.HistoryVersion-1] {
		if _, err := store.db.ExecContext(ctx, legacy.SQL); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.db.ExecContext(ctx, "INSERT INTO projects(id) VALUES('kept')"); err != nil {
		t.Fatal(err)
	}
	const badSQL = "CREATE TABLE must_rollback (id INT); INSERT INTO missing_table VALUES(1);"
	const badName = "invalid_test_migration.sql"
	plan := append(scripts, storage.SQLMigration{Filename: badName, SQL: badSQL, SHA256: hash(badSQL)})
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
	if version != sqlite.HistoryVersion-1 || partial != 0 || kept != 1 {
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

// TestHubMigration_ConcurrentStartupRecordsHistoryOnce verifies SQLite
// startup when independently opened Hub instances race on the same file.
func TestHubMigration_ConcurrentStartupRecordsHistoryOnce(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		version int
	}{
		{"fresh", 0},
		{"previous-release", 8},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "hub.sqlite")
			if scenario.version > 0 {
				store, err := Open(path, Options{})
				if err != nil {
					t.Fatal(err)
				}
				scripts, err := loadMigrations()
				if err != nil {
					t.Fatal(err)
				}
				prior, err := store.applyMigrations(t.Context(), scripts[:scenario.version])
				if err := errors.Join(err, store.Close()); err != nil {
					t.Fatal(err)
				}
				if prior.Version != scenario.version {
					t.Fatalf("fixture schema = %d, want %d", prior.Version, scenario.version)
				}
			}
			start := make(chan struct{})
			type result struct {
				status MigrationStatus
				err    error
			}
			const processes = 8
			results := make(chan result, processes)
			for range processes {
				go func() {
					<-start
					store, err := Open(path, Options{})
					if err != nil {
						results <- result{err: fmt.Errorf("open SQLite: %w", err)}
						return
					}
					status, err := store.Migrate(t.Context())
					if err != nil {
						err = fmt.Errorf("migrate SQLite: %w", err)
					} else if err = store.Ready(t.Context()); err != nil {
						err = fmt.Errorf("verify Hub readiness: %w", err)
					}
					results <- result{status, errors.Join(err, store.Close())}
				}()
			}
			close(start)
			var receipts, target int
			for range processes {
				got := <-results
				if got.err != nil {
					t.Errorf("concurrent Hub startup: %v", got.err)
					continue
				}
				receipts += len(got.status.Recorded)
				target = got.status.TargetVersion
				if got.status.Version != target || len(got.status.History) != target {
					t.Errorf("startup exposed inconsistent migration state: %+v", got.status)
				}
			}
			want := target - scenario.version
			if target == 0 || receipts != want {
				t.Fatalf("recorded %d changes, want %d, target schema %d", receipts, want, target)
			}
		})
	}
}

func TestHubMigration_WaitsForAnotherStartupWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	upgrader, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = upgrader.Close() })
	waiter, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = waiter.Close() })
	if _, err := waiter.db.ExecContext(ctx, "PRAGMA busy_timeout=5"); err != nil {
		t.Fatal(err)
	}

	held, err := upgrader.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback() }()
	canceled, cancelWait := context.WithTimeout(ctx, 45*time.Millisecond)
	_, err = waiter.Migrate(canceled)
	cancelWait()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for the startup writer lost the caller deadline: %v", err)
	}
	var pendingVersion int
	if err := waiter.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&pendingVersion); err != nil || pendingVersion != 0 {
		t.Fatalf("a canceled startup changed the schema marker: %d (%v)", pendingVersion, err)
	}

	type result struct {
		status MigrationStatus
		err    error
	}
	started := make(chan struct{})
	completed := make(chan result, 1)
	go func() {
		close(started)
		status, err := waiter.Migrate(ctx)
		completed <- result{status, err}
	}()
	<-started
	select {
	case early := <-completed:
		t.Fatalf("startup returned while the other writer still held its transaction: %v", early.err)
	case <-time.After(120 * time.Millisecond):
		// The held write outlives several attempts on the waiter's busy handler.
	}
	if err := held.Commit(); err != nil {
		t.Fatal(err)
	}
	finished := <-completed
	if finished.err != nil {
		t.Fatal(finished.err)
	}
	status := finished.status
	if status.Version != status.TargetVersion || len(status.Recorded) != status.Version || len(status.History) != status.Version {
		t.Fatalf("startup recorded an incomplete SQLite ledger: %+v", status)
	}
	if err := waiter.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	var busy int
	if err := waiter.db.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil || busy != 5 {
		t.Fatalf("startup changed the ordinary SQLite busy handler: %d (%v)", busy, err)
	}
}

func TestHubMigration_CurrentSchemaUsesReadSnapshotWhileWriterIsActive(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	writer, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	reader, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	if _, err := reader.db.ExecContext(ctx, "PRAGMA busy_timeout=5"); err != nil {
		t.Fatal(err)
	}

	held, err := writer.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback() }()
	if _, err := held.ExecContext(ctx, "UPDATE hub_content_identity SET document_cleanup_required=1 WHERE singleton=1"); err != nil {
		t.Fatal(err)
	}

	status, err := reader.Migrate(ctx)
	if err != nil {
		t.Fatalf("auditing a current database took the writer: %v", err)
	}
	if status.Version != status.TargetVersion || len(status.History) != status.TargetVersion || len(status.Recorded) != 0 {
		t.Fatalf("startup changed the already current ledger: %+v", status)
	}
	if err := reader.Ready(ctx); err != nil {
		t.Fatalf("readiness could not use the committed WAL state: %v", err)
	}
}

func TestHubMigration_RejectsBrokenPhysicalSchemaWithIntactLedger(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "schema-drift.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, "DROP TABLE writeback_outbox"); err != nil {
		t.Fatal(err)
	}
	if err := store.Ready(ctx); err == nil || !strings.Contains(err.Error(), "writeback_outbox") {
		t.Fatalf("intact SQL receipts concealed the missing writeback table: %v", err)
	}
	if _, err := store.Migrate(ctx); err == nil || !strings.Contains(err.Error(), "writeback_outbox") {
		t.Fatalf("startup accepted the damaged physical schema: %v", err)
	}
}

func loadMigrations() ([]storage.SQLMigration, error) { return sqlite.LoadMigrations() }

func (s *Store) applyMigrations(ctx context.Context, scripts []storage.SQLMigration) (MigrationStatus, error) {
	return sqlite.NewSchema(s.db, s.now).ApplyPlan(ctx, scripts)
}
