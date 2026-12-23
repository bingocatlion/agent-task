// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"

	"github.com/jackc/pgx/v5"
)

const migrationCutoverHelper = "MANTIS_TEST_MIGRATION_CUTOVER_PROCESS_ARGS"

func TestMigrationCutoverProcess(t *testing.T) {
	args := os.Getenv(migrationCutoverHelper)
	if args == "" {
		t.Skip("migration cutover child process")
	}
	var flags []string
	if err := json.Unmarshal([]byte(args), &flags); err != nil {
		t.Fatal(err)
	}
	os.Args = append([]string{os.Args[0]}, flags...)
	main()
	os.Exit(0)
}

func cutoverProcess(t *testing.T, ctx context.Context, env []string, flags ...string) *exec.Cmd {
	t.Helper()
	args, err := json.Marshal(flags)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMigrationCutoverProcess$")
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), migrationCutoverHelper+"="+string(args), "AGENTFLOW_SCHEDULER_ENABLED=false",
		"AGENTFLOW_SESSION_SECRET="+rand.Text(), "AGENTFLOW_API_URL=http://127.0.0.1:1",
		"AGENTFLOW_DRAIN_TIMEOUT=2s", "AGENTFLOW_CREDENTIAL_KEYS=")
	cmd.Env = append(cmd.Env, env...)
	return cmd
}

func testMySQLPostgresMigrationCutover(t *testing.T, mode string, source *sql.DB, sourceDSN string,
	plan executionDatabase, adminDSN, stageRole, envPrefix string, withIssueDispatch bool,
) {
	phase := "fixture-roles"
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("postgres-v2-cutover-stage=%s", phase)
		}
	})
	operatorDSN := os.Getenv(envPrefix + "POSTGRES_CUTOVER_DSN")
	runtimeDSN := os.Getenv(envPrefix + "POSTGRES_RUNTIME_DSN")
	if operatorDSN == "" || runtimeDSN == "" || mode != "activate" && mode != "abort" {
		t.Fatal("set explicit activate/abort fixture mode and separate PostgreSQL cutover and runtime DSNs")
	}
	ctx := t.Context()
	openAdmin := func() *sql.DB { return guardedPostgresReleaseConnection(t, adminDSN) }
	execAdmin := func(query string, args ...any) {
		t.Helper()
		admin := openAdmin()
		defer admin.Close()
		if _, err := admin.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	admin := openAdmin()
	var fixtureDB string
	if err := admin.QueryRowContext(ctx, "SELECT current_database()").Scan(&fixtureDB); err != nil {
		t.Fatal(err)
	}
	admin.Close()
	// These logins could not connect while the stage fixture held its ACL
	// fence. Admit them briefly to validate their actual database and identity.
	for _, dsn := range []string{operatorDSN, runtimeDSN} {
		u, err := url.Parse(dsn)
		if err != nil || u.Hostname() != "127.0.0.1" || u.Path != "/"+fixtureDB || u.User == nil || u.User.Username() == "" {
			t.Fatal("requires isolated PostgreSQL cutover fixture login on the staged database")
		}
		execAdmin("GRANT CONNECT ON DATABASE " + pgx.Identifier{fixtureDB}.Sanitize() + " TO " + pgx.Identifier{u.User.Username()}.Sanitize())
	}
	operator := guardedPostgresReleaseConnection(t, operatorDSN)
	runtime := guardedPostgresReleaseConnection(t, runtimeDSN)
	var database, operatorRole, runtimeDB, runtimeRole string
	if err := operator.QueryRowContext(ctx, "SELECT current_database(), current_user").Scan(&database, &operatorRole); err != nil {
		t.Fatal(err)
	}
	if err := runtime.QueryRowContext(ctx, "SELECT current_database(), current_user").Scan(&runtimeDB, &runtimeRole); err != nil ||
		runtimeDB != database || runtimeRole == operatorRole || stageRole == operatorRole || stageRole == runtimeRole {
		t.Fatalf("requires three different runtime, stage and cutover credentials on the same target: %v", err)
	}
	operator.Close()
	runtime.Close()

	dbName := pgx.Identifier{database}.Sanitize()
	operatorName := pgx.Identifier{operatorRole}.Sanitize()
	runtimeName := pgx.Identifier{runtimeRole}.Sanitize()
	stageName := pgx.Identifier{stageRole}.Sanitize()
	grantRuntime := func(role string) {
		roleName := pgx.Identifier{role}.Sanitize()
		for _, sql := range []string{
			"GRANT USAGE ON SCHEMA mantis_execution TO " + roleName,
			"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mantis_execution TO " + roleName,
			"REVOKE INSERT, UPDATE, DELETE ON mantis_execution.mantis_execution_schema_history FROM " + roleName,
			"REVOKE ALL ON mantis_execution.execution_migration_batches, mantis_execution.execution_migration_cutover FROM " + roleName,
			"GRANT USAGE ON ALL SEQUENCES IN SCHEMA mantis_execution TO " + roleName,
			"GRANT EXECUTE ON FUNCTION mantis_execution.execution_migration_runtime_allowed() TO " + roleName,
		} {
			execAdmin(sql)
		}
	}
	grantRuntime(runtimeRole)
	for _, sql := range []string{
		"GRANT USAGE ON SCHEMA mantis_execution TO " + operatorName,
		"GRANT SELECT ON ALL TABLES IN SCHEMA mantis_execution TO " + operatorName,
		"GRANT INSERT, UPDATE (state, decided_at) ON mantis_execution.execution_migration_cutover TO " + operatorName,
		"GRANT UPDATE ON mantis_execution.definition_revisions, mantis_execution.generic_templates, mantis_execution.issues," +
			" mantis_execution.project_members, mantis_execution.projects, mantis_execution.run_artifact_blob_chunks," +
			" mantis_execution.run_artifact_blobs, mantis_execution.run_artifacts, mantis_execution.run_dispatch_keys," +
			" mantis_execution.run_evals, mantis_execution.run_events, mantis_execution.run_logs, mantis_execution.run_nodes," +
			" mantis_execution.run_previews, mantis_execution.run_telemetry, mantis_execution.run_workspace_checkpoint_chunks," +
			" mantis_execution.run_workspace_checkpoints, mantis_execution.runner_tasks, mantis_execution.runs," +
			" mantis_execution.tasks, mantis_execution.issue_dispatch_attempts, mantis_execution.users, mantis_execution.workflows TO " + operatorName,
		"REVOKE CONNECT ON DATABASE " + dbName + " FROM " + stageName + ", " + runtimeName,
		"GRANT CONNECT ON DATABASE " + dbName + " TO " + operatorName,
	} {
		execAdmin(sql)
	}

	assertWorkerFenced := func(dsn, role string) {
		t.Helper()
		// Briefly grant test-only CONNECT to prove the actual startup gate
		// rejects the runtime even on a new physical connection.
		roleName := pgx.Identifier{role}.Sanitize()
		execAdmin("GRANT CONNECT ON DATABASE " + dbName + " TO " + roleName)
		attempt, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		command := cutoverProcess(t, attempt, []string{"MANTIS_EXECUTION_POSTGRES_DSN=" + dsn},
			"-db-driver=postgres", "-role=worker", "-addr=127.0.0.1:0", "-workspaces="+t.TempDir())
		output, err := command.CombinedOutput()
		execAdmin("REVOKE CONNECT ON DATABASE " + dbName + " FROM " + roleName)
		if err == nil || !strings.Contains(string(output), "runtime is fenced pending an authorized migration cutover") {
			t.Fatalf("regular PostgreSQL worker passed cutover startup or failed for the wrong reason: %v %s",
				err, bytes.ReplaceAll(output, []byte(dsn), []byte("[redacted]")))
		}
	}
	phase = "initial-worker-fence"
	assertWorkerFenced(runtimeDSN, runtimeRole)

	flags := []string{"-db-driver=mysql", "-db-project=" + plan.migrationProject, "-db-migration-batch=" + plan.migrationBatch,
		"-db-migration-source-sha256=" + plan.migrationSourceSHA, "-db-cutover-runtime-role=" + runtimeRole}
	command := func(action, mysqlDSN string) ([]byte, []byte, error) {
		t.Helper()
		attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		cmd := cutoverProcess(t, attempt, []string{"AGENTFLOW_MYSQL_DSN=" + mysqlDSN,
			"MANTIS_EXECUTION_POSTGRES_CUTOVER_DSN=" + operatorDSN}, append(append([]string{}, flags...), "-db-action="+action)...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		text := bytes.ReplaceAll(stderr.Bytes(), []byte(operatorDSN), []byte("[redacted]"))
		text = bytes.ReplaceAll(text, []byte(sourceDSN), []byte("[redacted]"))
		return out, text, err
	}
	reject := func(action, want string) {
		t.Helper()
		out, stderr, err := command(action, sourceDSN)
		if err == nil || len(out) != 0 || !strings.Contains(string(stderr), want) {
			t.Fatalf("%s expected %q without a receipt: %v %s", action, want, err, stderr)
		}
	}
	read := func(action, mysqlDSN, state string) string {
		t.Helper()
		out, stderr, err := command(action, mysqlDSN)
		var receipt struct{ BatchID, ProjectID, State string }
		if err != nil || json.Unmarshal(out, &receipt) != nil || receipt.BatchID != plan.migrationBatch ||
			receipt.ProjectID != plan.migrationProject || receipt.State != state {
			t.Fatalf("%s expected exact %s receipt: %v %s %s", action, state, err, stderr, out)
		}
		return string(out)
	}
	const prepare, activate, abort = "migration-prepare-activation", "migration-activate", "migration-abort"
	phase = "source-freeze"
	reject(activate, "prepared")
	reject(prepare, "persisted MySQL super_read_only")
	var previouslyPersisted bool
	err := source.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM performance_schema.persisted_variables
		WHERE LOWER(VARIABLE_NAME) = 'super_read_only')`).Scan(&previouslyPersisted)
	if err != nil || previouslyPersisted {
		t.Fatalf("isolated source unexpectedly has a persisted maintenance setting: %v", err)
	}
	if _, err := source.ExecContext(ctx, "SET PERSIST super_read_only = ON"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := source.Exec("RESET PERSIST IF EXISTS super_read_only"); err != nil {
			t.Error("restore isolated MySQL fixture boot settings:", err)
		}
	})

	phase = "source-provenance"
	admin = openAdmin()
	var sourceIdentity, anchor string
	if err := admin.QueryRowContext(ctx, `SELECT source_identity_sha256, anchor_sha256
		FROM mantis_execution.execution_migration_batches WHERE batch_id = $1`, plan.migrationBatch).Scan(&sourceIdentity, &anchor); err != nil {
		t.Fatal(err)
	}
	admin.Close()
	execAdmin(`UPDATE mantis_execution.execution_migration_batches SET source_identity_sha256 = NULL, anchor_sha256 = NULL WHERE batch_id = $1`, plan.migrationBatch)
	reject(prepare, "provenance")
	execAdmin(`UPDATE mantis_execution.execution_migration_batches SET source_identity_sha256 = repeat('0', 64), anchor_sha256 = $2 WHERE batch_id = $1`, plan.migrationBatch, anchor)
	reject(prepare, "source identity")
	execAdmin(`UPDATE mantis_execution.execution_migration_batches SET source_identity_sha256 = $2 WHERE batch_id = $1`, plan.migrationBatch, sourceIdentity)

	phase = "prepare-replay"
	prepared := read(prepare, sourceDSN, "prepared")
	if replay := read(prepare, sourceDSN, "prepared"); replay != prepared {
		t.Fatal("exact prepare replay changed the durable cutover receipt")
	}
	phase = "prepared-worker-fence"
	assertWorkerFenced(runtimeDSN, runtimeRole)
	const unavailableSource = "invalid and unreachable source DSN"
	if mode == "abort" {
		phase = "abort-replay"
		aborted := read(abort, unavailableSource, "aborted")
		if replay := read(abort, unavailableSource, "aborted"); replay != aborted {
			t.Fatal("exact abort replay did not recover its receipt")
		}
		reject(activate, "aborted")
		assertWorkerFenced(runtimeDSN, runtimeRole)
		if _, err := source.ExecContext(ctx, "SET GLOBAL read_only = OFF"); err != nil {
			t.Fatal(err)
		}
		if result, err := source.ExecContext(ctx, "UPDATE projects SET name = 'source resumed' WHERE id = ?", plan.migrationProject); err != nil {
			t.Fatal(err)
		} else if count, err := result.RowsAffected(); err != nil || count != 1 {
			t.Fatalf("source did not resume after the confirmed pre-activation abort: %d %v", count, err)
		}
		t.Logf("pre-activation abort kept regular worker fenced, then source accepted its original project write: %s", aborted)
		return
	}

	phase = "activate-replay"
	execAdmin(`UPDATE mantis_execution.users SET login_name = 'changed-cutover-account' WHERE id = 41`)
	reject(activate, "anchors differ")
	execAdmin(`UPDATE mantis_execution.users SET login_name = 'batch-fixture-writer' WHERE id = 41`)
	activated := read(activate, sourceDSN, "activated")
	if replay := read(activate, unavailableSource, "activated"); replay != activated {
		t.Fatal("exact activation replay required MySQL or changed its receipt")
	}
	reject(abort, "reverse migration")
	if store, err := repo.OpenPostgresExecution(ctx, runtimeDSN); err == nil {
		store.Close()
		t.Fatal("activation attestation unexpectedly granted database CONNECT")
	}
	phase = "activated-role-fences"
	execAdmin("GRANT CONNECT ON DATABASE " + dbName + " TO " + runtimeName)
	execAdmin(`UPDATE mantis_execution.execution_migration_cutover SET target_database_oid = 0`)
	assertWorkerFenced(runtimeDSN, runtimeRole)
	reject(activate, "different target database")
	execAdmin(`UPDATE mantis_execution.execution_migration_cutover SET target_database_oid =
		(SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())`)
	execAdmin("GRANT CONNECT ON DATABASE " + dbName + " TO " + runtimeName)
	grantRuntime(stageRole)
	assertWorkerFenced(plan.postgresStaging, stageRole)

	phase = "runtime-heartbeat"
	workerCtx, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	worker := cutoverProcess(t, workerCtx, []string{"MANTIS_EXECUTION_POSTGRES_DSN=" + runtimeDSN, "AGENTFLOW_INSTANCE_ID=fixture-cutover-worker"},
		"-db-driver=postgres", "-role=worker", "-addr=127.0.0.1:0", "-workspaces="+t.TempDir())
	var output bytes.Buffer
	worker.Stdout, worker.Stderr = &output, &output
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if worker.ProcessState == nil {
			_ = worker.Process.Kill()
			_ = worker.Wait()
		}
	}()
	target := openAdmin()
	defer target.Close()
	for {
		var ready bool
		err := target.QueryRowContext(workerCtx, `SELECT EXISTS(SELECT 1 FROM mantis_execution.engine_instances
			WHERE instance_id = 'fixture-cutover-worker' AND role = 'worker' AND lease_until > statement_timestamp())`).Scan(&ready)
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			break
		}
		select {
		case <-workerCtx.Done():
			t.Fatal(workerCtx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	phase = "runtime-shutdown"
	_ = worker.Process.Signal(syscall.SIGTERM)
	if err := worker.Wait(); err != nil {
		t.Fatalf("activated worker shutdown: %v %s", err, bytes.ReplaceAll(output.Bytes(), []byte(runtimeDSN), []byte("[redacted]")))
	}
	phase = "first-write-fences"
	if _, err := source.ExecContext(ctx, "UPDATE projects SET name = 'must not write' WHERE id = ?", plan.migrationProject); err == nil {
		t.Fatal("MySQL source still accepted writes after the target worker started")
	}
	reject(abort, "reverse migration")
	if replay := read(activate, unavailableSource, "activated"); replay != activated {
		t.Fatal("activation replay changed after the target worker's first write")
	}
	t.Logf("original runtime worker started after explicit CONNECT; MySQL remained fenced and reverse refused: %s", activated)
	reverseDSN := os.Getenv(envPrefix + "POSTGRES_REVERSE_DSN")
	var postgresAbandonment *issuestore.DispatchReservationAbandonReceipt
	if withIssueDispatch {
		phase = "issue-dispatch"
		postgresAbandonment = assertCutoverIssueDispatch(t, runtimeDSN, reverseDSN != "")
	}
	if reverseDSN != "" {
		phase = "reverse-plan"
		target.Close()
		t.Run("reverse_plan", func(t *testing.T) {
			testPostgresMySQLReversePlan(t, plan, sourceDSN, adminDSN, runtimeDSN, reverseDSN, database, operatorRole, runtimeRole, envPrefix, postgresAbandonment)
		})
	}
}

const batchPostgresIssueDispatchReason = "private post-activation abandonment"

func assertCutoverIssueDispatch(t *testing.T, runtimeDSN string, settleForReverse bool) *issuestore.DispatchReservationAbandonReceipt {
	t.Helper()
	ctx := t.Context()
	store, err := repo.OpenPostgresExecution(ctx, runtimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	linked, ok := store.Task("batch-fixture-linked-task")
	if !ok || linked.DispatchGeneration != 2 || linked.RunID != "batch-fixture-root" || linked.Status != "completed" {
		t.Fatalf("runtime lost the original linked task: %+v", linked)
	}
	const taskID = "batch-fixture-abandoned-task"
	const issueID = "batch-fixture-abandoned-issue"
	const projectID = "batch-fixture-project"
	abandoned, ok := store.Task(taskID)
	if !ok || !issuestore.IsAbandonedDispatch(abandoned) || abandoned.DispatchGeneration != 1 {
		t.Fatalf("runtime lost the original abandoned task: %+v", abandoned)
	}
	recovery, ok := repo.NewSQLIssueDispatchReservationRecovery(store.ProjectsRepo, store.IssuesRepo, store.RunsRepo)
	if !ok {
		t.Fatal("runtime lacks Issue dispatch recovery")
	}
	abandoner := recovery.(issuestore.DispatchReservationAbandoner)
	request := issuestore.DispatchReservationAbandonRequest{
		DispatchReservationRecoveryRequest: issuestore.DispatchReservationRecoveryRequest{
			ProjectID: projectID, IssueID: issueID, TaskID: taskID, ActorID: 41,
		},
		ExpectedGeneration: 1, Reason: batchIssueDispatchReason,
	}
	receipt, err := abandoner.AbandonIssueDispatchReservation(ctx, request)
	if err != nil || receipt.TaskID != taskID || receipt.Generation != 1 || receipt.AbandonedAt.Format(time.RFC3339Nano) != batchIssueDispatchFinishedAt {
		t.Fatalf("runtime did not replay the original abandonment receipt: %+v %v", receipt, err)
	}
	reserved, created, err := store.ReserveIssueDispatchAttempt(ctx, domain.Task{
		ID: taskID, IssueID: issueID, WorkflowID: abandoned.WorkflowID, Status: "queued",
	}, projectID)
	if err != nil || !created || reserved.ID != abandoned.ID || reserved.DispatchGeneration != 2 || !reserved.CreatedAt.Equal(abandoned.CreatedAt) {
		t.Fatalf("runtime did not re-reserve the original Task identity: %+v %v", reserved, err)
	}
	if !settleForReverse {
		return nil
	}
	request.ExpectedGeneration, request.Reason = reserved.DispatchGeneration, batchPostgresIssueDispatchReason
	settled, err := abandoner.AbandonIssueDispatchReservation(ctx, request)
	if err != nil || settled.TaskID != reserved.ID || settled.Generation != reserved.DispatchGeneration || settled.AbandonedAt.IsZero() {
		t.Fatalf("activated PostgreSQL runtime could not settle its new Issue dispatch attempt: %+v %v", settled, err)
	}
	return &settled
}
