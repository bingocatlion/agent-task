// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/migrations"

	"github.com/go-sql-driver/mysql"
)

func TestDispatchMigrationAuditRequiresMySQLAndExplicitProject(t *testing.T) {
	for _, tc := range []struct {
		name   string
		db     executionDatabase
		action string
		want   string
	}{
		{"no project", executionDatabase{driver: "mysql"}, dispatchMigrationAuditAction, "exact project ID"},
		{"padded project", executionDatabase{driver: "mysql", migrationProject: " project-a"}, dispatchMigrationAuditAction, "exact project ID"},
		{"different engine", executionDatabase{driver: "sqlite", migrationProject: "project-a"}, dispatchMigrationAuditAction, "requires -db-driver mysql"},
		{"different action", executionDatabase{driver: "mysql", migrationProject: "project-a"}, "status", "-db-project requires"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body bytes.Buffer
			err := tc.db.administer(t.Context(), tc.action, &body)
			if err == nil || !strings.Contains(err.Error(), tc.want) || body.Len() != 0 {
				t.Fatalf("expected %q with empty output, got %v and %q", tc.want, err, body.String())
			}
		})
	}
}

func TestMySQLDispatchMigrationAudit(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_DISPATCH_AUDIT_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_DISPATCH_AUDIT_DSN to an empty local MySQL fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL dispatch migration audit fixture DSN")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || host != "127.0.0.1" || config.Net != "tcp" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("requires an empty mantis_test_* MySQL database on 127.0.0.1")
	}
	ctx := t.Context()
	conn, err := executionstorage.ConnectMySQL(ctx, dsn, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	var tables int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("MySQL dispatch audit fixture must be empty, found %d tables (%v)", tables, err)
	}
	db := executionDatabase{driver: "mysql", mysql: dsn}
	verifyMySQLStartupAfterInterruptedMigration(t, db, conn)
	db.migrationProject = "project-a"
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	const actor int64 = 9007199254740993
	const input = "sanitized-input-never-in-audit"
	fingerprint := strings.Repeat("a", 64)
	exec(`INSERT INTO projects (id) VALUES ('project-a'), ('project-empty'), ('project-other')`)
	exec(`INSERT INTO users (id, login_name) VALUES (?, 'fixture-login-never-in-audit')`, actor)
	exec(`INSERT INTO issues (id, project_id) VALUES ('issue-a', 'project-a')`)
	exec(`INSERT INTO runs (id, workflow_id, status, admission_state, input, execution_context, snapshot)
		VALUES ('run-legacy', 'workflow-a', 'succeeded', 'released', ?,
		JSON_OBJECT('issueId', 'issue-a', 'responsibleUserId', CAST(? AS SIGNED)), JSON_OBJECT('id', 'workflow-a', 'projectId', 'project-a'))`, input, actor)
	exec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload)
		VALUES ('run-legacy', 'node-a', 'succeeded', 1, JSON_OBJECT('status', 'succeeded', 'output', 'node-output-never-in-audit'))`)
	exec(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at) VALUES
		('project-a', 'c_sealed', '', '', NOW(3)),
		('project-a', 'a_present', ?, 'run-legacy', NOW(3)),
		('project-a', 'b_deleted', ?, 'run-removed', NOW(3)),
		('project-other', 'other-ignored', 'invalid-fingerprint-ignored', 'run-other', NOW(3))`, fingerprint, fingerprint)

	read := func(project, wantError string) (executionstorage.MySQLDispatchMigrationAudit, string) {
		t.Helper()
		selected := db
		selected.migrationProject = project
		var body bytes.Buffer
		err := selected.administer(ctx, dispatchMigrationAuditAction, &body)
		if wantError != "" {
			if err == nil || !strings.Contains(err.Error(), wantError) || body.Len() != 0 {
				t.Fatalf("expected no manifest and error %q, got %v and %q", wantError, err, body.String())
			}
			return executionstorage.MySQLDispatchMigrationAudit{}, ""
		}
		if err != nil {
			t.Fatal(err)
		}
		var result executionstorage.MySQLDispatchMigrationAudit
		if err := json.Unmarshal(body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result, body.String()
	}
	got, body := read("project-a", "")
	want := executionstorage.MySQLDispatchMigrationAudit{
		Kind: "mysql-dispatch-migration-audit", Version: 1, ProjectID: "project-a",
		Dispatches: []executionstorage.MySQLDispatchAuditKey{
			{Key: "a_present", Fingerprint: fingerprint, RunID: "run-legacy", Disposition: "present", Run: &executionstorage.MySQLDispatchAuditRun{
				WorkflowID: "workflow-a", ResponsibleUserID: actor, Status: "succeeded",
			}},
			{Key: "b_deleted", Fingerprint: fingerprint, RunID: "run-removed", Disposition: "deleted"},
			{Key: "c_sealed", Disposition: "sealed"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected source dispatch manifest: %s", body)
	}
	for _, withheld := range []string{input, "fixture-login-never-in-audit", "node-output-never-in-audit", "project-other", "other-ignored"} {
		if strings.Contains(body, withheld) {
			t.Fatalf("unexpected field value %q in manifest", withheld)
		}
	}
	if _, repeat := read("project-a", ""); repeat != body {
		t.Fatal("the unchanged snapshot produced different manifest bytes")
	}
	if got, _ := read("project-empty", ""); got.Dispatches == nil || len(got.Dispatches) != 0 {
		t.Fatalf("empty project must contain an empty dispatch array: %+v", got)
	}
	read("PROJECT-A", "exact source project ID not found")
	read("missing", "exact source project ID not found")

	exec(`UPDATE runs SET status = 'running' WHERE id = 'run-legacy'`)
	read("project-a", "requires terminal status")
	exec(`UPDATE runs SET status = 'succeeded', lease_until = NOW(3) WHERE id = 'run-legacy'`)
	read("project-a", "cleared execution lease")
	exec(`UPDATE runs SET lease_until = NULL WHERE id = 'run-legacy'`)
	exec(`INSERT INTO runner_tasks (id, status, payload) VALUES ('task-a', 'failed', JSON_OBJECT('runId', 'run-legacy', 'error', 'lease expired'))`)
	read("project-a", "node or Runner work remains")
	exec(`DELETE FROM runner_tasks WHERE id = 'task-a'`)
	exec(`UPDATE run_nodes SET payload = JSON_SET(payload, '$.childRunId', 'run-unknown') WHERE run_id = 'run-legacy'`)
	read("project-a", "child execution outside this audit format")
	exec(`UPDATE run_nodes SET payload = JSON_REMOVE(payload, '$.childRunId') WHERE run_id = 'run-legacy'`)
	exec(`UPDATE issues SET project_id = 'project-other' WHERE id = 'issue-a'`)
	read("project-a", "linked issue is missing or belongs to another project")
	exec(`UPDATE issues SET project_id = 'project-a' WHERE id = 'issue-a'`)
	exec(`UPDATE runs SET execution_context = JSON_SET(execution_context, '$.responsibleUserId', 19) WHERE id = 'run-legacy'`)
	read("project-a", "inconsistent workflow or responsible account identity")
	exec(`UPDATE runs SET execution_context = JSON_SET(execution_context, '$.responsibleUserId', CAST(? AS SIGNED)) WHERE id = 'run-legacy'`, actor)
	exec(`UPDATE run_dispatch_keys SET run_id = 'run-legacy' WHERE dispatch_key = 'other-ignored'`)
	read("project-a", "associated with multiple dispatch keys")
	exec(`UPDATE run_dispatch_keys SET run_id = 'run-other' WHERE dispatch_key = 'other-ignored'`)
	if _, repeat := read("project-a", ""); repeat != body {
		t.Fatal("rejecting invalid snapshots changed the original manifest")
	}
	if err := db.administer(ctx, dispatchMigrationAuditAction, auditShortWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("audit should fail on incomplete JSON output: %v", err)
	}
	exec(`ALTER TABLE runner_tasks RENAME TO runner_tasks_missing`)
	read("project-a", "read MySQL dispatch audit associations")
	exec(`ALTER TABLE runner_tasks_missing RENAME TO runner_tasks`)
}

func verifyMySQLStartupAfterInterruptedMigration(t *testing.T, db executionDatabase, reader *sql.DB) {
	t.Helper()
	ctx := t.Context()
	if err := db.administer(ctx, "upgrade", io.Discard); err == nil || !strings.Contains(err.Error(), "requires an existing execution catalog") {
		t.Fatalf("upgrade accepted an empty catalog: %v", err)
	}
	installer, err := executionstorage.ConnectMySQL(ctx, db.mysql, true)
	if err != nil {
		t.Fatal(err)
	}
	defer installer.Close()
	ddl, err := migrations.ExecutionMySQL.ReadFile("001_run_obs_generated_columns.sql")
	if err != nil {
		t.Fatal(err)
	}
	firstPhase, _, found := strings.Cut(string(ddl), "ALTER TABLE run_logs")
	if !found {
		t.Fatal("the release migration is missing its second DDL phase")
	}
	const rawReason = "sensitive fixture diagnostic"
	rejectStartup := func(want string) {
		t.Helper()
		if service, err := repo.OpenMySQLExecution(ctx, db.mysql); err == nil {
			service.Close()
			t.Fatalf("startup accepted a catalog with %s", want)
		} else if !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), rawReason) {
			t.Fatalf("startup did not report %q safely: %v", want, err)
		}
	}
	failed, err := executionstorage.ApplyMySQL(ctx, installer, true, func(ctx context.Context, conn *sql.Conn) error {
		if err := repo.PrepareMySQLExecution(ctx, conn); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, firstPhase); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = '`+rawReason+`'`)
		return err
	})
	var signal *mysql.MySQLError
	if !errors.As(err, &signal) || signal.Number != 1644 || failed.Version != 0 || len(failed.Attempts) != 1 ||
		failed.Attempts[0].State != "failed" || failed.Attempts[0].Failure != "MySQL error 1644" {
		t.Fatalf("partial MySQL DDL failure was not audited categorically: %+v %v", failed.Attempts, err)
	}
	var firstApplied, secondApplied bool
	if err := reader.QueryRowContext(ctx, `SELECT
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='run_telemetry' AND column_name='adapter'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='run_logs' AND column_name='level')`).
		Scan(&firstApplied, &secondApplied); err != nil || !firstApplied || secondApplied {
		t.Fatalf("expected precisely one committed DDL phase: first=%t second=%t err=%v", firstApplied, secondApplied, err)
	}
	if _, err := reader.ExecContext(ctx, `INSERT INTO run_logs (run_id, seq, payload)
		VALUES ('retained-before-schema-upgrade', 1, JSON_OBJECT('level','warning','message','retained legacy log'))`); err != nil {
		t.Fatal(err)
	}

	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, err := executionstorage.ApplyMySQL(interrupted, installer, false, func(ctx context.Context, _ *sql.Conn) error {
		cancel()
		return ctx.Err()
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled installer did not return its cancellation: %v", err)
	}
	pending, err := executionstorage.AuditMySQL(ctx, reader)
	if err != nil || pending.Version != 0 || len(pending.Attempts) != 2 || pending.Attempts[1].State != "running" ||
		pending.Attempts[0] != failed.Attempts[0] {
		t.Fatalf("independent read lost a failed or interrupted attempt: %+v %v", pending.Attempts, err)
	}
	rejectStartup(pending.Attempts[1].BatchID + " running")
	if err := db.administer(ctx, "upgrade", io.Discard); err != nil {
		t.Fatal(err)
	}
	applied, err := executionstorage.AuditMySQL(ctx, reader)
	if err != nil || applied.Version != applied.TargetVersion || len(applied.Pending) != 0 || len(applied.Attempts) != len(applied.History)+2 ||
		applied.Attempts[0] != failed.Attempts[0] || applied.Attempts[1].BatchID != pending.Attempts[1].BatchID ||
		applied.Attempts[1].State != "interrupted" || applied.Attempts[1].Failure != "installer session ended" {
		t.Fatalf("upgrade did not preserve and resolve the original audit attempts: %+v %v", applied.Attempts, err)
	}
	var message, level string
	if err := reader.QueryRowContext(ctx, `SELECT JSON_UNQUOTE(JSON_EXTRACT(payload,'$.message')), level FROM run_logs
		WHERE run_id='retained-before-schema-upgrade' AND seq=1`).Scan(&message, &level); err != nil || message != "retained legacy log" || level != "warning" {
		t.Fatalf("upgrade changed the original log or omitted its generated level: message=%q level=%q err=%v", message, level, err)
	}
	last := applied.History[len(applied.History)-1]
	replaceHash := func(hash string) {
		t.Helper()
		if _, err := reader.ExecContext(ctx, `UPDATE mantis_execution_schema_history SET sha256 = ?
			WHERE version = ? AND batch_id = ?`, hash, last.Version, last.BatchID); err != nil {
			t.Fatal(err)
		}
	}
	replaceHash(strings.Repeat("0", 64))
	rejectStartup("schema audit mismatch")
	replaceHash(last.SHA256)
	if _, err := reader.ExecContext(ctx, `ALTER TABLE run_logs DROP KEY idx_run_logs_run_level`); err != nil {
		t.Fatal(err)
	}
	rejectStartup("idx_run_logs_run_level is missing")
	if _, err := reader.ExecContext(ctx, `ALTER TABLE run_logs ADD KEY idx_run_logs_run_level (run_id, level)`); err != nil {
		t.Fatal(err)
	}
	restored, err := executionstorage.AuditMySQL(ctx, reader)
	if err != nil || !reflect.DeepEqual(restored, applied) {
		t.Fatalf("startup audit modified the original migration ledger: %v", err)
	}
	svc, err := repo.OpenMySQLExecution(ctx, db.mysql)
	if err != nil {
		t.Fatalf("startup could not open the repaired catalog: %v", err)
	}
	svc.Close()
}

type auditShortWriter struct{}

func (auditShortWriter) Write(body []byte) (int, error) {
	return len(body) - 1, nil
}
