// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresMySQLReversePlanCLIRequiresDedicatedSource(t *testing.T) {
	base := executionDatabase{driver: "postgres", migrationProject: "scope", migrationBatch: "stage-1",
		migrationSourceSHA: strings.Repeat("a", 64), cutoverRuntimeRole: "runtime",
		postgres: "must not use runtime login", postgresCutover: "must not use cutover login"}
	for _, tc := range []struct {
		name, want string
		change     func(*executionDatabase)
	}{
		{"source driver", "-db-driver postgres", func(db *executionDatabase) { db.driver = "mysql" }},
		{"batch", "-db-migration-batch", func(db *executionDatabase) { db.migrationBatch = "" }},
		{"source digest", "-db-migration-source-sha256", func(db *executionDatabase) { db.migrationSourceSHA = "unqualified" }},
		{"original runtime", "-db-cutover-runtime-role", func(db *executionDatabase) { db.cutoverRuntimeRole = "" }},
		{"separate export login", "MANTIS_EXECUTION_POSTGRES_REVERSE_DSN", func(*executionDatabase) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := base
			tc.change(&db)
			var out bytes.Buffer
			err := db.administer(t.Context(), migrationReversePlanAction, &out)
			if err == nil || !strings.Contains(err.Error(), tc.want) || out.Len() != 0 {
				t.Fatalf("expected reverse preparation refusal without a receipt: %v", err)
			}
		})
	}
}

func testPostgresMySQLReversePlan(t *testing.T, plan executionDatabase, originalDSN, adminDSN, runtimeDSN, readerDSN, database, cutoverRole, runtimeRole, envPrefix string,
	postgresAbandonment *issuestore.DispatchReservationAbandonReceipt,
) {
	// Keep this fixture's assertion lines visible in the hosted evidence.
	ctx := t.Context()
	awaitDrain := postgresReverseFixtureDrain(t, adminDSN, database)
	execAdmin := func(query string, args ...any) {
		t.Helper()
		db := guardedPostgresReleaseConnection(t, adminDSN)
		defer db.Close()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			failPostgresV2Reverse(t, "admin-sql", postgresV2ReverseFailureKind(err, ""))
		}
	}
	u, err := url.Parse(readerDSN)
	if err != nil || u.Hostname() != "127.0.0.1" || u.Path != "/"+database || u.User == nil ||
		u.User.Username() == "" || u.User.Username() == runtimeRole || u.User.Username() == cutoverRole {
		t.Fatal("requires a dedicated reverse export login on the exact isolated target")
	}
	reader := pgx.Identifier{u.User.Username()}.Sanitize()
	runtime := pgx.Identifier{runtimeRole}.Sanitize()
	operator := pgx.Identifier{cutoverRole}.Sanitize()
	dbName := pgx.Identifier{database}.Sanitize()
	for _, sql := range []string{
		"GRANT CONNECT ON DATABASE " + dbName + " TO " + reader,
		"GRANT USAGE ON SCHEMA mantis_execution TO " + reader,
		"GRANT SELECT ON ALL TABLES IN SCHEMA mantis_execution TO " + reader,
	} {
		execAdmin(sql)
	}
	connection := guardedPostgresReleaseConnection(t, readerDSN)
	_, err = connection.ExecContext(ctx, "UPDATE mantis_execution.runs SET status = status WHERE FALSE")
	connection.Close()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		failPostgresV2Reverse(t, "reader-write-denial", postgresV2ReverseFailureKind(err, ""))
	}

	const rootID, childID, taskID, issueID = "pg-reverse-root", "pg-reverse-child", "pg-reverse-task", "batch-fixture-issue"
	workbench, err := repo.OpenPostgresExecution(ctx, runtimeDSN)
	if err != nil {
		failPostgresV2Reverse(t, "runtime-open", postgresV2ReverseFailureKind(err, ""))
	}
	defer workbench.Close()
	leaf, found := workbench.Workflow("batch-workflow")
	if !found {
		t.Fatal("activated runtime could not read its original workflow")
	}
	family := domain.WorkflowDefinition{ID: "pg-reverse-family", ProjectID: plan.migrationProject, Name: "Reverse fixture LOOP", AutoSelectSandbox: true,
		Nodes: []domain.WorkflowNode{{ID: "sub", Type: "sop", SOPWorkflowID: leaf.ID}}}
	if err := workbench.PutWorkflow(family); err != nil {
		failPostgresV2Reverse(t, "runtime-seed", postgresV2ReverseFailureKind(err, ""))
	}
	family, err = workbench.PublishWorkflow(family.ID)
	if err != nil {
		failPostgresV2Reverse(t, "runtime-seed", postgresV2ReverseFailureKind(err, ""))
	}
	execution := domain.TelemetryContext{ProjectID: plan.migrationProject, IssueID: issueID, TaskID: taskID, ResponsibleUserID: 41}
	root := domain.Run{ID: rootID, WorkflowID: family.ID, WorkflowSnapshot: family, Status: "succeeded", AdmissionState: "released",
		CreatedAt: time.Now().UTC(), Input: "private reverse fixture execution input", ExecutionContext: execution,
		Nodes: map[string]*domain.NodeRun{"sub": {NodeID: "sub", Status: "succeeded", ChildRunID: childID, Attempt: 1}}}
	if run, created, err := workbench.CreateDispatchedRun(root, runstore.Dispatch{
		ProjectID: plan.migrationProject, DispatchKey: "postgres_origin", Fingerprint: strings.Repeat("e", 64),
	}); err != nil || !created || run.ID != rootID {
		if err != nil {
			failPostgresV2Reverse(t, "runtime-seed", postgresV2ReverseFailureKind(err, ""))
		}
		failPostgresV2Reverse(t, "runtime-seed", "dispatch-mismatch")
	}
	execution.ParentRunID, execution.ParentNodeID, execution.WorkspaceRunID = rootID, "sub", rootID
	child := domain.Run{ID: childID, WorkflowID: leaf.ID, WorkflowSnapshot: leaf, Status: "succeeded", AdmissionState: "released",
		CreatedAt: time.Now().UTC(), ExecutionContext: execution,
		Nodes: map[string]*domain.NodeRun{"review": {NodeID: "review", Status: "succeeded", Attempt: 1}}}
	if err := workbench.PutRun(child); err != nil {
		failPostgresV2Reverse(t, "runtime-seed", postgresV2ReverseFailureKind(err, ""))
	}
	if err := workbench.PutTask(domain.Task{ID: taskID, RunID: rootID, IssueID: issueID, WorkflowID: family.ID, Status: "completed", DispatchMode: "rerun"}); err != nil {
		failPostgresV2Reverse(t, "runtime-seed", postgresV2ReverseFailureKind(err, ""))
	}
	issue, exists := workbench.Issue(issueID)
	if !exists {
		t.Fatal("activated runtime could not read its original Issue")
	}
	issue.ID, issue.ProjectID, issue.WorkflowID = issueID, plan.migrationProject, family.ID
	issue.LatestTaskID, issue.Status, issue.Title = taskID, "in_review", "Post-activation review"
	if err := workbench.PutIssue(issue); err != nil {
		failPostgresV2Reverse(t, "runtime-seed", postgresV2ReverseFailureKind(err, ""))
	}

	flags := []string{"-db-driver=postgres", "-db-action=" + migrationReversePlanAction, "-db-project=" + plan.migrationProject,
		"-db-migration-batch=" + plan.migrationBatch, "-db-migration-source-sha256=" + plan.migrationSourceSHA}
	command := func(dsn, role string) ([]byte, []byte, error) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		cmd := cutoverProcess(t, deadline, []string{"MANTIS_EXECUTION_POSTGRES_REVERSE_DSN=" + dsn,
			"AGENTFLOW_MYSQL_DSN=unavailable-and-must-not-be-contacted"}, append(append([]string{}, flags...), "-db-cutover-runtime-role="+role)...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil && deadline.Err() != nil {
			err = deadline.Err()
		}
		return out, bytes.ReplaceAll(stderr.Bytes(), []byte(dsn), []byte("[redacted]")), err
	}
	expectDrained := false
	reject := func(dsn, role, want string) {
		t.Helper()
		if expectDrained {
			awaitDrain()
		}
		out, stderr, err := command(dsn, role)
		if len(out) != 0 {
			failPostgresV2Reverse(t, "cli-refusal", "unexpected-receipt")
		}
		if err == nil || !strings.Contains(string(stderr), want) {
			failPostgresV2Reverse(t, "cli-refusal", postgresV2ReverseFailureKind(err, string(stderr)))
		}
	}
	read := func() (executionstorage.PostgresMySQLReversePlan, string) {
		t.Helper()
		awaitDrain()
		out, stderr, err := command(readerDSN, runtimeRole)
		var result executionstorage.PostgresMySQLReversePlan
		if err != nil {
			failPostgresV2Reverse(t, "cli-read", postgresV2ReverseFailureKind(err, string(stderr)))
		}
		if json.Unmarshal(out, &result) != nil {
			failPostgresV2Reverse(t, "cli-read", "invalid-json")
		}
		return result, string(out)
	}

	reject(runtimeDSN, runtimeRole, "restricted receipt privileges")
	execAdmin("GRANT UPDATE ON mantis_execution.runs TO " + reader)
	reject(readerDSN, runtimeRole, "SELECT-only")
	execAdmin("REVOKE UPDATE ON mantis_execution.runs FROM " + reader)
	reject(readerDSN, runtimeRole, "not offline")
	workbench.Close()
	execAdmin("REVOKE CONNECT ON DATABASE " + dbName + " FROM " + runtime + ", " + operator)
	execAdmin("ALTER ROLE " + runtime + " NOLOGIN")
	awaitDrain()
	secondReader := guardedPostgresReleaseConnection(t, readerDSN)
	reject(readerDSN, runtimeRole, "drained primary with fsync enabled")
	if err := secondReader.Close(); err != nil {
		failPostgresV2Reverse(t, "fixture-drain", postgresV2ReverseFailureKind(err, ""))
	}
	expectDrained = true
	reject(readerDSN, cutoverRole, "runtime role conflicts")

	execAdmin(`UPDATE mantis_execution.execution_migration_cutover SET target_database_oid = 0`)
	reject(readerDSN, runtimeRole, "different target database")
	execAdmin(`UPDATE mantis_execution.execution_migration_cutover SET target_database_oid =
		(SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())`)
	execAdmin(`UPDATE mantis_execution.runs SET owner_instance_id = 'vanished-worker', lease_until = statement_timestamp() + interval '1 minute' WHERE id = $1`, rootID)
	reject(readerDSN, runtimeRole, "active execution")
	execAdmin(`UPDATE mantis_execution.runs SET owner_instance_id = NULL, lease_until = NULL WHERE id = $1`, rootID)

	original, encoded := read()
	wantFormat, wantTasks, wantAttempts := "sha256/sql-settled-history-manifest-v1", 1, 0
	if postgresAbandonment != nil {
		wantFormat, wantTasks, wantAttempts = "sha256/sql-settled-history-manifest-v2", 3, 5
		assertReverseIssueDispatchReceiptPrivacy(t, []byte(encoded))
	}
	attemptCount, hasAttempts := original.Counts["issue_dispatch_attempts"]
	if !original.ReadOnly || original.ProjectID != plan.migrationProject || original.BatchID != plan.migrationBatch ||
		original.OriginalSourceSHA256 != plan.migrationSourceSHA || len(original.SourceSHA256) != 64 ||
		original.DigestFormat != wantFormat || hasAttempts != (postgresAbandonment != nil) || attemptCount != wantAttempts ||
		original.Counts["runs"] != 3 || original.Counts["tasks"] != wantTasks || original.Counts["run_dispatch_keys"] != 4 ||
		original.Counts["run_artifact_blob_chunks"] != 2 || strings.Contains(encoded, root.Input) || strings.Contains(encoded, "postgres_origin") ||
		strings.Contains(encoded, readerDSN) {
		t.Fatalf("reverse plan did not report the complete nonsecret original and post-cutover settled history: %+v", original)
	}
	var foundRoot, foundChild bool
	for _, item := range original.Runs {
		foundRoot = foundRoot || item.RunID == rootID && item.RootRunID == rootID && item.TaskID == taskID && item.Origin == "postgres-origin"
		foundChild = foundChild || item.RunID == childID && item.RootRunID == rootID && item.ParentRunID == rootID && item.Origin == "postgres-origin"
	}
	if !foundRoot || !foundChild {
		t.Fatal("reverse manifest lost the real post-activation parent/child and Task receipt")
	}
	if _, repeated := read(); repeated != encoded {
		t.Fatal("unchanged reverse source did not return the same manifest")
	}
	if postgresAbandonment != nil {
		execAdmin(`UPDATE mantis_execution.issue_dispatch_attempts SET state = 'reserved', actor_id = 0, reason = '', finished_at = ''
			WHERE task_id = $1 AND generation = $2`, postgresAbandonment.TaskID, postgresAbandonment.Generation)
		reject(readerDSN, runtimeRole, "every source reservation to settle or be abandoned")
		execAdmin(`UPDATE mantis_execution.issue_dispatch_attempts SET state = 'abandoned', actor_id = $3, reason = $4, finished_at = $5
			WHERE task_id = $1 AND generation = $2`, postgresAbandonment.TaskID, postgresAbandonment.Generation,
			postgresAbandonment.ActorID, postgresAbandonment.Reason, postgresAbandonment.AbandonedAt.Format(time.RFC3339Nano))
		execAdmin(`UPDATE mantis_execution.issue_dispatch_attempts SET reason = 'same-count PostgreSQL attempt drift'
			WHERE task_id = $1 AND generation = $2`, postgresAbandonment.TaskID, postgresAbandonment.Generation)
		changed, _ := read()
		if changed.SourceSHA256 == original.SourceSHA256 || !maps.Equal(changed.Counts, original.Counts) {
			t.Fatal("same-count Issue dispatch attempt change did not change the portable digest")
		}
		execAdmin(`UPDATE mantis_execution.issue_dispatch_attempts SET reason = $3 WHERE task_id = $1 AND generation = $2`,
			postgresAbandonment.TaskID, postgresAbandonment.Generation, postgresAbandonment.Reason)
	}
	execAdmin(`UPDATE mantis_execution.run_logs SET payload = jsonb_set(payload, '{message}', '"same-count drift"') WHERE run_id = 'batch-fixture-root'`)
	changed, _ := read()
	if changed.SourceSHA256 == original.SourceSHA256 || changed.Counts["run_logs"] != original.Counts["run_logs"] {
		t.Fatal("same-count log change failed to change the portable digest")
	}
	execAdmin(`UPDATE mantis_execution.run_logs SET payload = jsonb_set(payload, '{message}', '"batch-private-native-proof"') WHERE run_id = 'batch-fixture-root'`)
	execAdmin(`UPDATE mantis_execution.run_artifact_blob_chunks SET data = set_byte(data, 1, 70) WHERE run_id = 'batch-fixture-root' AND sequence = 1`)
	reject(readerDSN, runtimeRole, "artifact bytes disagree")
	execAdmin(`UPDATE mantis_execution.run_artifact_blob_chunks SET data = set_byte(data, 1, 49) WHERE run_id = 'batch-fixture-root' AND sequence = 1`)
	if _, restored := read(); restored != encoded {
		t.Fatal("restored source did not reproduce the original reverse manifest")
	}

	source := guardedPostgresReleaseConnection(t, readerDSN)
	// The CLI opens its own session and requires every other session drained.
	source.SetMaxIdleConns(0)
	defer source.Close()
	awaitDrain()
	intent := executionstorage.MySQLPostgresCutover{MySQLPostgresMigrationBatch: executionstorage.MySQLPostgresMigrationBatch{
		ProjectID: plan.migrationProject, BatchID: plan.migrationBatch, SourceSHA256: plan.migrationSourceSHA}, RuntimeRole: runtimeRole}
	verified, err := executionstorage.PlanPostgresMySQLReverse(ctx, source, intent, func(ctx context.Context, tx *sql.Tx) error {
		var readOnly string
		if err := tx.QueryRowContext(ctx, "SHOW transaction_read_only").Scan(&readOnly); err != nil {
			return err
		}
		if readOnly != "on" {
			return errors.New("reverse source transaction was not read-only")
		}
		return repo.CheckPostgresExecutionCatalog(ctx, tx)
	})
	if err != nil {
		failPostgresV2Reverse(t, "storage-snapshot", postgresV2ReverseFailureKind(err, ""))
	}
	if verified.SourceSHA256 != original.SourceSHA256 {
		failPostgresV2Reverse(t, "storage-snapshot", "digest-mismatch")
	}
	t.Logf("read-only reverse evidence: batch=%s runs=%d artifacts=%d digest=%s", original.BatchID,
		original.Counts["runs"], original.Counts["run_artifacts"], original.SourceSHA256)

	execAdmin(`UPDATE mantis_execution.run_dispatch_keys SET created_at = '2026-12-15 10:12:13.123456+00'
		WHERE dispatch_key = 'postgres_origin'`)
	execAdmin(`UPDATE mantis_execution.runs SET usage_json = 'null'::jsonb WHERE id = $1`, rootID)
	execAdmin(`UPDATE mantis_execution.runs SET usage_json = NULL WHERE id = $1`, childID)
	execAdmin(`INSERT INTO mantis_execution.users (id, login_name) VALUES (9007199254740993, 'reverse-large-id')`)
	testPostgresMySQLReverseStageInput(t, source, intent, execAdmin, read, awaitDrain,
		"GRANT CONNECT ON DATABASE "+dbName+" TO "+operator, "REVOKE CONNECT ON DATABASE "+dbName+" FROM "+operator)
	if candidateDSN := os.Getenv(envPrefix + "MYSQL_REVERSE_CANDIDATE_DSN"); candidateDSN != "" {
		expected, originalEncoding := read()
		awaitDrain()
		t.Run("reverse_candidate", func(t *testing.T) {
			testPostgresMySQLReverseCandidate(t, originalDSN, readerDSN, runtimeDSN, candidateDSN, envPrefix, intent, expected, execAdmin, read, postgresAbandonment)
		})
		if _, current := read(); current != originalEncoding {
			t.Fatal("candidate staging changed the PostgreSQL source manifest")
		}
	}
}

func postgresReverseFixtureDrain(t *testing.T, adminDSN, database string) func() {
	t.Helper()
	maintenance, err := url.Parse(adminDSN)
	if err != nil || maintenance.Hostname() != "127.0.0.1" || maintenance.Path != "/"+database || !strings.HasPrefix(database, "mantis_test_") {
		t.Fatal("PostgreSQL reverse fixture requires a loopback maintenance connection to observe its isolated target")
	}
	// Observe backend disappearance from outside the target database so the
	// observer itself never participates in the production drain fence.
	maintenance.Path, maintenance.RawPath = "/postgres", ""
	observer, err := executionstorage.ConnectPostgres(t.Context(), maintenance.String())
	if err != nil {
		failPostgresV2Reverse(t, "fixture-drain", postgresV2ReverseFailureKind(err, ""))
	}
	t.Cleanup(func() { observer.Close() })
	return func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			var drained bool
			err := observer.QueryRowContext(ctx, `SELECT NOT EXISTS (
				SELECT 1 FROM pg_catalog.pg_stat_activity WHERE datname = $1)`, database).Scan(&drained)
			if err != nil {
				failPostgresV2Reverse(t, "fixture-drain", postgresV2ReverseFailureKind(err, ""))
			}
			if drained {
				return
			}
			select {
			case <-ctx.Done():
				failPostgresV2Reverse(t, "fixture-drain", "deadline-exceeded")
			case <-tick.C:
			}
		}
	}
}

func testPostgresMySQLReverseStageInput(t *testing.T, source *sql.DB, intent executionstorage.MySQLPostgresCutover,
	execAdmin func(string, ...any), read func() (executionstorage.PostgresMySQLReversePlan, string), awaitDrain func(), grantWriter, revokeWriter string,
) {
	expected, encoded := read()
	seen := make(map[string]int)
	for table := range expected.Counts {
		seen[table] = 0
	}
	var dispatchTime, jsonNull, sqlNull, bigID, task, firstChunk, lastChunk bool
	stage := func(digest string, prepare func(executionstorage.PostgresMySQLReverseStageInput) (func(executionstorage.PostgresMySQLReverseStageRow) error, error)) error {
		awaitDrain()
		return executionstorage.WithPostgresMySQLReverseStageInput(t.Context(), source, intent, digest, repo.CheckPostgresExecutionCatalog, prepare)
	}
	err := stage(expected.SourceSHA256, func(input executionstorage.PostgresMySQLReverseStageInput) (func(executionstorage.PostgresMySQLReverseStageRow) error, error) {
		reencoded, err := json.Marshal(input.Plan)
		if err != nil || string(reencoded) != strings.TrimSpace(encoded) || input.Version != executionstorage.PostgresMySQLReverseStageInputVersion ||
			len(input.OriginalMySQLIdentitySHA256) != 64 || len(input.ForwardDispatchSHA256) != 64 {
			t.Fatal("stage input does not match the independently generated reverse plan and its forward provenance")
		}
		return func(row executionstorage.PostgresMySQLReverseStageRow) error {
			seen[row.Table]++
			value := func(column string) any {
				pos := slices.Index(row.Columns, column)
				if pos < 0 {
					t.Fatalf("stage input is missing %s.%s", row.Table, column)
				}
				return row.Values[pos]
			}
			switch row.Table {
			case "users":
				if value("login_name") == "reverse-large-id" {
					bigID = value("id") == int64(9007199254740993)
				}
			case "run_dispatch_keys":
				if value("dispatch_key") == "postgres_origin" {
					instant, ok := value("created_at").(time.Time)
					dispatchTime = ok && instant.Equal(time.Date(2026, 12, 15, 10, 12, 13, 123456000, time.UTC)) &&
						value("run_id") == "pg-reverse-root" && value("fingerprint") == strings.Repeat("e", 64)
				}
			case "runs":
				switch value("id") {
				case "pg-reverse-root":
					raw, ok := value("usage_json").(json.RawMessage)
					jsonNull = ok && string(raw) == "null"
				case "pg-reverse-child":
					sqlNull = value("usage_json") == nil
				}
			case "tasks":
				task = task || value("id") == "pg-reverse-task" && value("run_id") == "pg-reverse-root" &&
					value("issue_id") == "batch-fixture-issue" && value("status") == "completed"
			case "run_artifact_blob_chunks":
				if value("run_id") != "batch-fixture-root" || value("blob_id") != "batch-fixture-blob" {
					t.Fatal("artifact chunk lost its owning Run or original blob ID")
				}
				body := value("data").([]byte)
				switch value("sequence") {
				case int64(0):
					firstChunk = bytes.Equal(body, bytes.Repeat([]byte{0x00, 0xa1, 0xff, 0x24}, runstore.ArtifactChunkBytes/4))
				case int64(1):
					lastChunk = bytes.Equal(body, []byte{0xfb, 0x31, 0x00, 0xe2, 0x33})
				}
			}
			return nil
		}, nil
	})
	if err != nil {
		failPostgresV2Reverse(t, "stage-input-export", postgresV2ReverseFailureKind(err, ""))
	}
	if !maps.Equal(seen, expected.Counts) || !dispatchTime || !jsonNull || !sqlNull ||
		!bigID || !task || !firstChunk || !lastChunk {
		failPostgresV2Reverse(t, "stage-input-export", "typed-rows-mismatch")
	}

	rejectStage := func(digest, reason string) {
		t.Helper()
		prepared := false
		err := stage(digest, func(executionstorage.PostgresMySQLReverseStageInput) (func(executionstorage.PostgresMySQLReverseStageRow) error, error) {
			prepared = true
			return func(executionstorage.PostgresMySQLReverseStageRow) error { return nil }, nil
		})
		if prepared {
			failPostgresV2Reverse(t, "stage-input-refusal", "unexpected-prepare")
		}
		if err == nil || !strings.Contains(err.Error(), reason) {
			failPostgresV2Reverse(t, "stage-input-refusal", postgresV2ReverseFailureKind(err, ""))
		}
	}
	rejectStage(strings.Repeat("f", 64), "source digest changed")

	execAdmin(`UPDATE mantis_execution.issues SET payload = jsonb_set(payload, '{reversePrecision}', '0.1'::jsonb)
		WHERE id = 'batch-fixture-issue'`)
	inexact, _ := read()
	rejectStage(inexact.SourceSHA256, "JSON number")
	execAdmin(`UPDATE mantis_execution.issues SET payload = payload - 'reversePrecision' WHERE id = 'batch-fixture-issue'`)

	execAdmin(`UPDATE mantis_execution.users SET created_at = TIMESTAMP '2000-01-01 01:00:00 BC' AT TIME ZONE 'UTC'
		WHERE login_name = 'reverse-large-id'`)
	bc, _ := read()
	rejectStage(bc.SourceSHA256, "timestamp outside")
	execAdmin(`UPDATE mantis_execution.users SET created_at = NULL WHERE login_name = 'reverse-large-id'`)

	execAdmin(`INSERT INTO mantis_execution.issue_comments (id, issue_id, payload)
		VALUES ('reverse-comment', 'batch-fixture-issue', '{}')`)
	rejectStage(expected.SourceSHA256, "issue_comments")
	execAdmin(`DELETE FROM mantis_execution.issue_comments WHERE id = 'reverse-comment'`)

	execAdmin(`UPDATE mantis_execution.run_logs SET seq = 8 WHERE run_id = 'batch-fixture-root' AND seq = 3`)
	beyondCursor, _ := read()
	rejectStage(beyondCursor.SourceSHA256, "cursor or scope")
	execAdmin(`UPDATE mantis_execution.run_logs SET seq = 3 WHERE run_id = 'batch-fixture-root' AND seq = 8`)

	execAdmin(`UPDATE mantis_execution.run_artifact_blob_chunks SET data = set_byte(data, 1, 70) WHERE run_id = 'batch-fixture-root' AND sequence = 1`)
	rejectStage(expected.SourceSHA256, "artifact bytes disagree")
	execAdmin(`UPDATE mantis_execution.run_artifact_blob_chunks SET data = set_byte(data, 1, 49) WHERE run_id = 'batch-fixture-root' AND sequence = 1`)

	execAdmin(`UPDATE mantis_execution.runs SET workspace_host = 'fixture-only', workspace_cleaned_at = created_at,
		execution_context = execution_context || '{"executionRunnerId":"fixture-runner"}'::jsonb WHERE id = 'pg-reverse-root'`)
	execAdmin(`INSERT INTO mantis_execution.runner_tasks (id, runner_id, status, payload)
		VALUES ('reverse-cleanup', 'fixture-runner', 'success', '{"action":"cleanup_run","runId":"pg-reverse-root"}')`)
	cleaned, _ := read()
	rejectStage(cleaned.SourceSHA256, "runner_tasks")
	execAdmin(`DELETE FROM mantis_execution.runner_tasks WHERE id = 'reverse-cleanup'`)
	execAdmin(`UPDATE mantis_execution.runs SET workspace_host = '', workspace_cleaned_at = NULL,
		execution_context = execution_context - 'executionRunnerId' WHERE id = 'pg-reverse-root'`)

	execAdmin(`UPDATE mantis_execution.execution_migration_batches SET run_ids = run_ids || '["fixture-missing-run"]'::jsonb`)
	rejectStage(expected.SourceSHA256, "missing original Run")
	execAdmin(`UPDATE mantis_execution.execution_migration_batches SET run_ids = run_ids - 'fixture-missing-run'`)

	visitorFailed := errors.New("fixture failed while receiving a chunk")
	err = stage(expected.SourceSHA256, func(executionstorage.PostgresMySQLReverseStageInput) (func(executionstorage.PostgresMySQLReverseStageRow) error, error) {
		return func(row executionstorage.PostgresMySQLReverseStageRow) error {
			if row.Table == "run_artifact_blob_chunks" {
				return visitorFailed
			}
			return nil
		}, nil
	})
	if !errors.Is(err, visitorFailed) {
		failPostgresV2Reverse(t, "stage-input-visitor", postgresV2ReverseFailureKind(err, ""))
	}
	emitted := 0
	err = stage(expected.SourceSHA256, func(executionstorage.PostgresMySQLReverseStageInput) (func(executionstorage.PostgresMySQLReverseStageRow) error, error) {
		execAdmin(grantWriter)
		return func(executionstorage.PostgresMySQLReverseStageRow) error {
			emitted++
			return nil
		}, nil
	})
	execAdmin(revokeWriter)
	if emitted == 0 {
		failPostgresV2Reverse(t, "stage-input-final-fence", "no-rows-emitted")
	}
	if err == nil || !strings.Contains(err.Error(), "source stopped being offline") {
		failPostgresV2Reverse(t, "stage-input-final-fence", postgresV2ReverseFailureKind(err, ""))
	}
	if _, restored := read(); restored != encoded {
		t.Fatal("source rows changed across stage-input success and refusal")
	}
}

func failPostgresV2Reverse(t *testing.T, stage, kind string) {
	t.Helper()
	t.Fatalf("postgres-v2-failure=%s/%s", stage, kind)
}

// Map local errors and captured child stderr to fixed labels. Never emit their text.
func postgresV2ReverseFailureKind(err error, detail string) string {
	if err == nil {
		return "unexpected-success"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline-exceeded"
	}
	if errors.Is(err, context.Canceled) {
		return "context-canceled"
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return "postgres-error"
	}
	if detail == "" {
		detail = err.Error()
	}
	if strings.Contains(detail, "drained primary with fsync enabled") {
		if strings.Contains(detail, "source stopped being offline") {
			return "fence-final-drained-primary"
		}
		return "fence-initial-drained-primary"
	}
	for _, entry := range []struct{ message, kind string }{
		{"CONNECT revoked from PUBLIC", "fence-connect-grants"},
		{"source stopped being offline", "fence-final"},
		{"source is not offline", "fence-initial"},
		{"restricted receipt privileges", "receipt-privileges"},
		{"SELECT-only", "reader-privileges"},
		{"runtime role conflicts", "runtime-role"},
		{"different target database", "database-identity"},
		{"active execution", "active-execution"},
		{"source reservation to settle or be abandoned", "unsettled-reservation"},
		{"artifact bytes disagree", "artifact-content"},
		{"source digest changed", "source-digest"},
	} {
		if strings.Contains(detail, entry.message) {
			return entry.kind
		}
	}
	return "unclassified-error"
}
