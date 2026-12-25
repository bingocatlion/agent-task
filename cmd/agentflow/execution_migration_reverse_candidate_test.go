// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/go-sql-driver/mysql"
)

var reverseCandidateFixtureRelations = []string{
	"users", "projects", "project_members", "issues", "tasks", "workflows",
	"generic_templates", "definition_revisions", "runs", "run_dispatch_keys",
	"run_nodes", "run_events", "run_logs", "run_telemetry", "run_artifacts",
	"run_artifact_blobs", "run_artifact_blob_chunks",
}

const reverseCandidateFixtureJournal = "execution_reverse_migration_batches"

type reverseCandidateFixture struct {
	admin      *sql.DB
	binding    executionstorage.MySQLReverseCandidate
	writerDSN  string
	readerDSN  string
	runtimeDSN string
	handoffDSN string
}

func testPostgresMySQLReverseCandidate(t *testing.T, originalDSN, pgReaderDSN, pgRuntimeDSN, candidateDSN, envPrefix string,
	forward executionstorage.MySQLPostgresCutover, plan executionstorage.PostgresMySQLReversePlan, pgExecAdmin func(string, ...any),
	readPlan func() (executionstorage.PostgresMySQLReversePlan, string), postgresAbandonment *issuestore.DispatchReservationAbandonReceipt,
) {
	t.Helper()
	ctx := t.Context()
	originalAdmin := guardedBatchMySQL(t, os.Getenv(envPrefix+"MYSQL_ADMIN_DSN"))
	originalAdmin.SetMaxIdleConns(0)
	defer originalAdmin.Close()
	var originalUUID, originalDB string
	if err := originalAdmin.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid, DATABASE()").Scan(&originalUUID, &originalDB); err != nil {
		t.Fatal("read original frozen MySQL fixture identity")
	}
	originalReader := guardedBatchMySQL(t, originalDSN)
	var sourceUUID, sourceDB string
	err := originalReader.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid, DATABASE()").Scan(&sourceUUID, &sourceDB)
	originalReader.Close()
	if err != nil || originalUUID != sourceUUID || originalDB != sourceDB {
		t.Fatal("original MySQL fixture credentials belong to different instances or databases")
	}
	assertReverseOriginalStillFrozen(t, originalAdmin, forward.ProjectID)

	fixture := prepareReverseCandidateFixture(t, candidateDSN, originalUUID)
	withIssueDispatch := postgresAbandonment != nil
	if withIssueDispatch {
		fixture.exec(t, "GRANT INSERT ON "+quoteReverseCandidateFixtureName(fixture.binding.Database)+
			".issue_dispatch_attempts TO 'reverse_e2e_writer'@'%'")
	}
	intent := executionstorage.MySQLReverseCandidateIntent{
		Candidate: fixture.binding, Forward: forward, ReverseSHA256: plan.SourceSHA256,
	}
	const unavailableSource = "fixture-source-unavailable-after-candidate-commit"
	command := func(action string, intent executionstorage.MySQLReverseCandidateIntent, original, postgres string) ([]byte, string, error) {
		t.Helper()
		roleDSN := fixture.writerDSN
		writerDSN, readerDSN := fixture.writerDSN, unavailableSource
		if action == migrationReverseVerifyAction {
			roleDSN = fixture.readerDSN
			writerDSN, readerDSN = unavailableSource, fixture.readerDSN
		}
		probe := openReverseCandidateFixture(t, roleDSN)
		awaitReverseCandidateFixtureClients(t, probe)
		if err := probe.Close(); err != nil {
			t.Fatal("close candidate fixture client before starting CLI")
		}
		attempt, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		cmd := cutoverProcess(t, attempt, []string{
			reverseMySQLWriterEnv + "=" + writerDSN, reverseMySQLReaderEnv + "=" + readerDSN,
			reverseMySQLSourceEnv + "=" + original, "MANTIS_EXECUTION_POSTGRES_REVERSE_DSN=" + postgres,
			"AGENTFLOW_MYSQL_DSN=" + unavailableSource, "MANTIS_EXECUTION_POSTGRES_DSN=" + unavailableSource,
		}, reverseCandidateCLIFlags(action, intent)...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		for _, credential := range []string{fixture.writerDSN, fixture.readerDSN, originalDSN, pgReaderDSN} {
			if bytes.Contains(stderr.Bytes(), []byte(credential)) || bytes.Contains(out, []byte(credential)) {
				t.Fatal("reverse candidate CLI printed a fixture credential")
			}
		}
		if withIssueDispatch {
			assertReverseIssueDispatchReceiptPrivacy(t, out)
		}
		return out, stderr.String(), err
	}
	assertRollback := func() {
		t.Helper()
		writer := openReverseCandidateFixture(t, fixture.writerDSN)
		defer writer.Close()
		assertEmptyReverseCandidateFixture(t, writer)
		if withIssueDispatch {
			var count int
			if err := writer.QueryRowContext(ctx, "SELECT COUNT(*) FROM issue_dispatch_attempts").Scan(&count); err != nil || count != 0 {
				t.Fatalf("failed candidate stage left %d Issue dispatch attempts: %v", count, err)
			}
		}
		assertReverseOriginalStillFrozen(t, originalAdmin, forward.ProjectID)
	}
	var postgresHistory reverseFixtureIssueDispatchHistory
	if withIssueDispatch {
		// The PostgreSQL source can describe its current state, but the candidate
		// must still reconcile its original attempts with the pinned frozen MySQL source.
		pgExecAdmin(`UPDATE mantis_execution.issue_dispatch_attempts SET reason = 'modified forward evidence'
			WHERE task_id = 'batch-fixture-abandoned-task' AND generation = 1`)
		alteredPlan, _ := readPlan()
		changed := intent
		changed.ReverseSHA256 = alteredPlan.SourceSHA256
		if changed.ReverseSHA256 == intent.ReverseSHA256 {
			t.Fatal("original attempt drift did not change the reverse plan")
		}
		out, detail, err := command(migrationReverseStageAction, changed, originalDSN, pgReaderDSN)
		pgExecAdmin(`UPDATE mantis_execution.issue_dispatch_attempts SET reason = $1
			WHERE task_id = 'batch-fixture-abandoned-task' AND generation = 1`, batchIssueDispatchReason)
		if err == nil || len(out) != 0 || !strings.Contains(detail, "Issue dispatch") {
			t.Fatalf("candidate accepted a changed original Issue dispatch attempt: %v %s", err, detail)
		}
		assertRollback()
		reader := guardedPostgresReleaseConnection(t, pgReaderDSN)
		postgresHistory = readReverseFixtureIssueDispatchHistory(t, reader, "mantis_execution.")
		reader.Close()
	}

	fixture.exec(t, `CREATE TRIGGER reverse_fixture_fail_receipt BEFORE INSERT ON execution_reverse_migration_batches
		FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'isolated late candidate journal failure'`)
	out, detail, err := command(migrationReverseStageAction, intent, originalDSN, pgReaderDSN)
	if err == nil || len(out) != 0 || !strings.Contains(detail, "error 1644") {
		t.Fatalf("candidate did not reach its injected late journal failure: %v %s", err, detail)
	}
	assertRollback()
	fixture.exec(t, "DROP TRIGGER reverse_fixture_fail_receipt")

	stagedOutput, detail, err := command(migrationReverseStageAction, intent, originalDSN, pgReaderDSN)
	var staged executionstorage.MySQLReverseCandidateReceipt
	if err != nil || json.Unmarshal(stagedOutput, &staged) != nil || staged.ReverseSHA256 != plan.SourceSHA256 || staged.DigestFormat != plan.DigestFormat ||
		!maps.Equal(staged.Counts, plan.Counts) || staged.CompletedAt.IsZero() {
		t.Fatalf("real candidate CLI stage diverged from its source plan: %v %s", err, detail)
	}
	for _, source := range []string{"", unavailableSource} {
		out, detail, err := command(migrationReverseStageAction, intent, source, source)
		if err != nil || !bytes.Equal(stagedOutput, out) {
			t.Fatalf("candidate CLI could not replay the exact receipt without its two sources: %v %s", err, detail)
		}
	}
	changed := intent
	changed.ReverseSHA256 = strings.Repeat("f", 64)
	out, detail, err = command(migrationReverseStageAction, changed, unavailableSource, unavailableSource)
	if err == nil || len(out) != 0 || !strings.Contains(detail, "different staging batch") {
		t.Fatalf("candidate CLI did not reject a different reverse digest: %v %s", err, detail)
	}

	fixture.exec(t, "ALTER USER 'reverse_e2e_writer'@'%' ACCOUNT LOCK")
	fixture.exec(t, "ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK")
	out, detail, err = command(migrationReverseVerifyAction, intent, unavailableSource, unavailableSource)
	if err != nil || !bytes.Equal(stagedOutput, out) {
		t.Fatalf("independent candidate CLI reader did not verify the committed receipt: %v %s", err, detail)
	}
	fixture.exec(t, "UPDATE run_logs SET payload = JSON_SET(payload, '$.message', 'candidate drift') WHERE run_id = 'batch-fixture-root'")
	out, detail, err = command(migrationReverseVerifyAction, intent, unavailableSource, unavailableSource)
	if err == nil || len(out) != 0 || !strings.Contains(detail, "exact PostgreSQL manifest") {
		t.Fatalf("independent candidate CLI verifier accepted changed log content: %v %s", err, detail)
	}
	fixture.exec(t, "UPDATE run_logs SET payload = JSON_SET(payload, '$.message', 'batch-private-native-proof') WHERE run_id = 'batch-fixture-root'")
	if withIssueDispatch {
		fixture.exec(t, `UPDATE issue_dispatch_attempts SET finished_at = '2026-11-02T02:15:02.450912346Z'
			WHERE task_id = 'batch-fixture-abandoned-task' AND generation = 1`)
		out, detail, err = command(migrationReverseVerifyAction, intent, unavailableSource, unavailableSource)
		if err == nil || len(out) != 0 || !strings.Contains(detail, "exact PostgreSQL manifest") {
			t.Fatalf("independent verifier accepted changed Issue dispatch receipt time: %v %s", err, detail)
		}
		fixture.exec(t, `UPDATE issue_dispatch_attempts SET finished_at = '`+batchIssueDispatchFinishedAt+`'
			WHERE task_id = 'batch-fixture-abandoned-task' AND generation = 1`)
		fixture.exec(t, `UPDATE tasks SET payload = JSON_SET(payload, '$.legacyNumber', 9007199254740992) WHERE id = 'batch-fixture-linked-task'`)
		out, detail, err = command(migrationReverseVerifyAction, intent, unavailableSource, unavailableSource)
		if err == nil || len(out) != 0 || !strings.Contains(detail, "exact PostgreSQL manifest") {
			t.Fatalf("independent verifier accepted changed Issue dispatch Task payload: %v %s", err, detail)
		}
		fixture.exec(t, `UPDATE tasks SET payload = JSON_SET(payload, '$.legacyNumber', 9007199254740993) WHERE id = 'batch-fixture-linked-task'`)
	}
	out, detail, err = command(migrationReverseVerifyAction, intent, unavailableSource, unavailableSource)
	if err != nil || !bytes.Equal(stagedOutput, out) {
		t.Fatalf("restored candidate CLI did not recover its original verification: %v %s", err, detail)
	}
	reader := openReverseCandidateFixture(t, fixture.readerDSN)
	defer reader.Close()
	if _, err := reader.ExecContext(ctx, "UPDATE execution_reverse_migration_batches SET receipt = receipt"); err == nil {
		t.Fatal("candidate verifier unexpectedly had journal write permissions")
	}
	assertReverseCandidateNativeRows(t, reader)
	if withIssueDispatch {
		assertReverseFixtureIssueDispatchHistory(t, postgresHistory, readReverseFixtureIssueDispatchHistory(t, reader, ""), *postgresAbandonment)
	}
	if err := reader.Close(); err != nil {
		t.Fatal("close independent verifier before repository readback")
	}
	assertReverseCandidateRepository(t, fixture.readerDSN, forward.ProjectID)

	assertReverseOriginalStillFrozen(t, originalAdmin, forward.ProjectID)
	if runtime, err := executionstorage.ConnectPostgres(ctx, pgRuntimeDSN); err == nil {
		runtime.Close()
		t.Fatal("original PostgreSQL runtime connected after reverse candidate staging")
	}
	var locked *mysql.MySQLError
	if runtime, err := executionstorage.ConnectMySQL(ctx, fixture.runtimeDSN, false); err == nil {
		runtime.Close()
		t.Fatal("candidate runtime account connected after independent verification")
	} else if !errors.As(err, &locked) || locked.Number != 3118 {
		t.Fatal("candidate runtime authentication did not report a locked account")
	}
	t.Logf("three-store reverse stage verified: batch=%s runs=%d dispatches=%d artifacts=%d digest=%s",
		staged.BatchID, staged.Counts["runs"], staged.Counts["run_dispatch_keys"], staged.Counts["run_artifacts"], staged.ReverseSHA256)
	handoffEnv := "MANTIS_EXECUTION_TEST_REVERSE_HANDOFF_"
	if withIssueDispatch {
		handoffEnv = envPrefix + "REVERSE_HANDOFF_"
	}
	if mode := os.Getenv(handoffEnv + "MODE"); mode != "" {
		t.Run("reverse_handoff_"+mode, func(t *testing.T) {
			testPostgresMySQLReverseHandoff(t, originalAdmin, originalDSN, pgReaderDSN, pgRuntimeDSN, pgExecAdmin, fixture, intent, out,
				mode, os.Getenv(handoffEnv+"BINARY"), postgresAbandonment)
		})
	}
}

func prepareReverseCandidateFixture(t *testing.T, dsn, originalUUID string) reverseCandidateFixture {
	t.Helper()
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid disposable MySQL reverse candidate fixture DSN")
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || host != "127.0.0.1" || cfg.Net != "tcp" || !strings.HasPrefix(cfg.DBName, "mantis_test_reverse_e2e_") {
		t.Fatal("requires a loopback mantis_test_reverse_e2e_* MySQL candidate database")
	}
	ctx := t.Context()
	admin, err := executionstorage.ConnectMySQL(ctx, dsn, true)
	if err != nil {
		t.Fatal("connect candidate fixture release installer")
	}
	admin.SetMaxIdleConns(0)
	t.Cleanup(func() { admin.Close() })
	var uuid string
	var clean bool
	err = admin.QueryRowContext(ctx, `SELECT @@GLOBAL.server_uuid, DATABASE() = ? AND VERSION() LIKE '8.4.%'
		AND NOT @@GLOBAL.read_only AND NOT @@GLOBAL.super_read_only AND @@GLOBAL.event_scheduler IN ('OFF','DISABLED')
		AND @@GLOBAL.performance_schema AND @@GLOBAL.innodb_flush_log_at_trx_commit = 1
		AND (NOT @@GLOBAL.log_bin OR @@GLOBAL.sync_binlog = 1)
		AND NOT EXISTS (SELECT 1 FROM performance_schema.replication_connection_configuration)
		AND NOT EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE())
		AND NOT EXISTS (SELECT 1 FROM information_schema.SCHEMATA
			WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys', DATABASE()))
		AND NOT EXISTS (SELECT 1 FROM mysql.user WHERE User IN ('reverse_e2e_writer','reverse_e2e_reader','reverse_e2e_runtime'))`,
		cfg.DBName).Scan(&uuid, &clean)
	if err != nil || !clean || uuid == "" || uuid == originalUUID {
		t.Fatalf("requires a fresh durable, separate MySQL 8.4 reverse candidate with events disabled: %v", err)
	}
	fixture := reverseCandidateFixture{
		admin: admin, binding: executionstorage.MySQLReverseCandidate{
			ServerUUID: uuid, Database: cfg.DBName, WriterAccount: "reverse_e2e_writer@%", ReaderAccount: "reverse_e2e_reader@%",
		},
	}
	if audit, err := executionstorage.ApplyMySQL(ctx, admin, true, repo.PrepareMySQLExecution); err != nil || audit.Version != audit.TargetVersion {
		t.Fatalf("initialize real candidate release catalog: %v", err)
	}
	widenReverseCandidateFixtureDates(t, fixture)
	fixture.exec(t, `CREATE TABLE execution_reverse_migration_batches (
		slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1),
		receipt JSON NOT NULL
	) ENGINE=InnoDB`)
	database := quoteReverseCandidateFixtureName(cfg.DBName)
	makeAccount := func(name string, locked bool) string {
		t.Helper()
		password := rand.Text()
		grantee := "'" + name + "'@'%'"
		lockClause := ""
		if locked {
			lockClause = " ACCOUNT LOCK"
		}
		fixture.exec(t, "CREATE USER "+grantee+" IDENTIFIED BY '"+password+"'"+lockClause)
		config := cfg.Clone()
		config.User, config.Passwd = name, password
		return config.FormatDSN()
	}
	fixture.writerDSN = makeAccount("reverse_e2e_writer", false)
	fixture.readerDSN = makeAccount("reverse_e2e_reader", true)
	fixture.runtimeDSN = makeAccount("reverse_e2e_runtime", true)
	for _, name := range []string{"reverse_e2e_writer", "reverse_e2e_reader"} {
		grantee := " TO '" + name + "'@'%'"
		fixture.exec(t, "GRANT SELECT ON "+database+".*"+grantee)
		fixture.exec(t, "GRANT SELECT ON performance_schema.threads"+grantee)
		fixture.exec(t, "GRANT SELECT ON performance_schema.replication_connection_configuration"+grantee)
		fixture.exec(t, "GRANT SELECT (User, Host, account_locked, Super_priv, Create_user_priv, Grant_priv) ON mysql.user"+grantee)
	}
	for _, relation := range append(append([]string{}, reverseCandidateFixtureRelations...), reverseCandidateFixtureJournal) {
		fixture.exec(t, "GRANT INSERT ON "+database+"."+quoteReverseCandidateFixtureName(relation)+" TO 'reverse_e2e_writer'@'%'")
	}
	if err := repo.CheckMySQLExecutionCatalog(ctx, admin); err != nil {
		t.Fatalf("verify release runtime catalog after candidate preparation: %v", err)
	}
	return fixture
}

func widenReverseCandidateFixtureDates(t *testing.T, fixture reverseCandidateFixture) {
	t.Helper()
	args := make([]any, len(reverseCandidateFixtureRelations))
	for i, name := range reverseCandidateFixtureRelations {
		args[i] = name
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(args)), ",")
	rows, err := fixture.admin.QueryContext(t.Context(), `SELECT TABLE_NAME, COLUMN_NAME, IS_NULLABLE, COLUMN_DEFAULT, EXTRA
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (`+placeholders+`)
		AND DATA_TYPE = 'datetime' AND DATETIME_PRECISION < 6 ORDER BY TABLE_NAME, ORDINAL_POSITION`, args...)
	if err != nil {
		t.Fatal("inspect MySQL candidate fixture timestamp columns")
	}
	defer rows.Close()
	var ddl []string
	for rows.Next() {
		var table, column, nullable, extra string
		var priorDefault sql.NullString
		if err := rows.Scan(&table, &column, &nullable, &priorDefault, &extra); err != nil {
			t.Fatal(err)
		}
		if extra != "" || priorDefault.Valid {
			t.Fatalf("fixture needs an explicit precision migration for %s.%s with a default or generated attribute", table, column)
		}
		nullClause := " NOT NULL"
		if nullable == "YES" {
			nullClause = " NULL"
		}
		ddl = append(ddl, "ALTER TABLE "+quoteReverseCandidateFixtureName(table)+
			" MODIFY COLUMN "+quoteReverseCandidateFixtureName(column)+" DATETIME(6)"+nullClause)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	for _, query := range ddl {
		fixture.exec(t, query)
	}
}

func (fixture reverseCandidateFixture) exec(t *testing.T, query string) {
	t.Helper()
	if _, err := fixture.admin.ExecContext(t.Context(), query); err != nil {
		var server *mysql.MySQLError
		if errors.As(err, &server) {
			t.Fatalf("configure guarded MySQL reverse fixture (error %d)", server.Number)
		}
		t.Fatalf("configure guarded MySQL reverse fixture (%T)", err)
	}
}

func quoteReverseCandidateFixtureName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func openReverseCandidateFixture(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	database, err := executionstorage.ConnectMySQL(t.Context(), dsn, false)
	if err != nil {
		t.Fatal("connect isolated candidate fixture operation account")
	}
	database.SetMaxOpenConns(1)
	database.SetMaxIdleConns(1)
	return database
}

func awaitReverseCandidateFixtureClients(t *testing.T, database *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()
	count := -1
	for {
		// Wait for short-lived fixture clients to disconnect. The production
		// candidate operation independently validates the full thread fence.
		err := database.QueryRowContext(ctx, `SELECT COUNT(*) FROM performance_schema.threads
			WHERE TYPE = 'FOREGROUND' AND PROCESSLIST_ID IS NOT NULL AND PROCESSLIST_ID <> CONNECTION_ID()
				AND PROCESSLIST_USER IS NOT NULL`).Scan(&count)
		if err == nil && count == 0 {
			return
		}
		if err != nil && ctx.Err() == nil {
			t.Fatalf("read candidate fixture foreground client count (%T)", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("candidate fixture still has %d other authenticated foreground clients", count)
		case <-poll.C:
		}
	}
}

func assertEmptyReverseCandidateFixture(t *testing.T, database *sql.DB) {
	t.Helper()
	for _, table := range append(append([]string{}, reverseCandidateFixtureRelations...), reverseCandidateFixtureJournal) {
		var count int
		if err := database.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+quoteReverseCandidateFixtureName(table)).Scan(&count); err != nil || count != 0 {
			t.Fatalf("late candidate failure left %d rows in %s: %v", count, table, err)
		}
	}
}

func assertReverseOriginalStillFrozen(t *testing.T, database *sql.DB, projectID string) {
	t.Helper()
	ctx := t.Context()
	var frozen bool
	err := database.QueryRowContext(ctx, `SELECT @@GLOBAL.super_read_only AND @@GLOBAL.persisted_globals_load AND EXISTS (
		SELECT 1 FROM performance_schema.persisted_variables WHERE LOWER(VARIABLE_NAME) = 'super_read_only'
		AND UPPER(VARIABLE_VALUE) IN ('ON', '1'))`).Scan(&frozen)
	if err != nil || !frozen {
		t.Fatalf("original MySQL lost its persisted maintenance fence: %v", err)
	}
	_, err = database.ExecContext(ctx, "UPDATE projects SET name = 'unexpected original write in disposable fixture' WHERE id = ?", projectID)
	var refused *mysql.MySQLError
	if !errors.As(err, &refused) || refused.Number != 1290 {
		t.Fatal("original MySQL did not reject a DBA write through its durable read-only fence")
	}
}

func assertReverseCandidateNativeRows(t *testing.T, reader *sql.DB) {
	t.Helper()
	var oldTime, newTime string
	var preserved bool
	err := reader.QueryRowContext(t.Context(), `SELECT
		(SELECT DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s.%f') FROM run_dispatch_keys WHERE dispatch_key = 'batch_original'),
		(SELECT DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s.%f') FROM run_dispatch_keys WHERE dispatch_key = 'postgres_origin'),
		EXISTS (SELECT 1 FROM runs WHERE id = 'pg-reverse-child' AND usage_json IS NULL)
		AND EXISTS (SELECT 1 FROM runs WHERE id = 'pg-reverse-root' AND usage_json IS NOT NULL AND JSON_TYPE(usage_json) = 'NULL')
		AND EXISTS (SELECT 1 FROM users WHERE id = 9007199254740993 AND login_name = 'reverse-large-id')`).Scan(&oldTime, &newTime, &preserved)
	if err != nil || !preserved || oldTime != "2026-11-02 01:10:01.123000" || newTime != "2026-12-15 10:12:13.123456" {
		t.Fatalf("native MySQL candidate lost timestamps, typed nulls, or the large account ID: %v", err)
	}
}

func assertReverseCandidateRepository(t *testing.T, dsn, projectID string) {
	t.Helper()
	ctx := t.Context()
	store, err := repo.OpenMySQLExecution(ctx, dsn)
	if err != nil {
		t.Fatalf("open candidate through the normal MySQL repository: %v", err)
	}
	defer store.Close()
	for _, item := range []struct {
		key, fingerprint, id string
		want                 error
	}{
		{"batch_original", strings.Repeat("e", 64), "batch-fixture-root", nil},
		{"batch_sealed", "", "", runstore.ErrRunDispatchSealed},
		{"batch_deleted", strings.Repeat("d", 64), "", runstore.ErrRunDispatchDeleted},
		{"postgres_origin", strings.Repeat("e", 64), "pg-reverse-root", nil},
	} {
		run, err := store.RunForDispatch(projectID, item.key, item.fingerprint)
		if !errors.Is(err, item.want) || run.ID != item.id {
			t.Fatalf("candidate did not preserve %s dispatch identity: %v", item.key, err)
		}
	}
	parent, err := store.RunWithNodes("pg-reverse-root")
	child, childErr := store.RunWithNodes("pg-reverse-child")
	if err != nil || childErr != nil || parent.Status != "succeeded" || child.Status != "succeeded" ||
		parent.Nodes["sub"] == nil || parent.Nodes["sub"].ChildRunID != child.ID || child.ExecutionContext.ParentRunID != parent.ID {
		t.Fatal("candidate normal repository lost the PostgreSQL parent/child family")
	}
	issue, haveIssue := store.Issue("batch-fixture-issue")
	task, haveTask := store.Task("pg-reverse-task")
	head, haveHead := store.Workflow("pg-reverse-family")
	originalRevision, haveRevision := store.WorkflowRevision("batch-workflow", "batch-revision")
	project, haveProject, projectErr := store.ProjectMembership(projectID)
	if !haveIssue || !haveTask || !haveHead || !haveRevision || !haveProject || projectErr != nil ||
		project.OwnerID != 41 || issue.LatestTaskID != task.ID || issue.Title != "Post-activation review" ||
		task.IssueID != issue.ID || task.RunID != parent.ID || task.Status != "completed" ||
		task.WorkflowID != head.ID || originalRevision.Version != 1 {
		t.Fatal("candidate lost project ownership, settled Issue Task, or workflow revision anchors")
	}
	logs, err := store.QueryRunLogs("batch-fixture-root", "", 0, 0, false, false, 8)
	if err != nil || logs.Sequence != 7 || len(logs.Logs) != 1 || logs.Logs[0].ID != "batch-log" || logs.Logs[0].Sequence != 3 {
		t.Fatalf("candidate did not preserve original log cursor and row: %v", err)
	}
	artifact, blob, err := store.OpenArtifactContent(ctx, "batch-fixture-root", "batch-binary-artifact")
	if err != nil {
		t.Fatal(err)
	}
	defer blob.Close()
	_, err = blob.Seek(int64(runstore.ArtifactChunkBytes)-2, io.SeekStart)
	if err != nil {
		t.Fatal(err)
	}
	tail, err := io.ReadAll(blob)
	if err != nil || artifact.Size != int64(runstore.ArtifactChunkBytes)+5 ||
		!bytes.Equal(tail, []byte{0xff, 0x24, 0xfb, 0x31, 0x00, 0xe2, 0x33}) {
		t.Fatalf("candidate did not preserve cross-chunk artifact range (%d bytes): %v", len(tail), err)
	}
}
