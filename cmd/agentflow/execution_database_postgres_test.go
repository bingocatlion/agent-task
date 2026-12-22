// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path"
	"reflect"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"github.com/jackc/pgx/v5"
)

func TestPostgresExecutionReleaseLifecycle(t *testing.T) {
	const releaseVersion = 8
	db := executionDatabase{driver: "postgres",
		postgres:          os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_RUNTIME_DSN"),
		postgresMigration: os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_MIGRATOR_DSN"),
	}
	if db.postgres == "" || db.postgresMigration == "" {
		t.Skip("set PostgreSQL execution runtime and migrator DSNs for an empty acceptance database")
	}
	ctx := t.Context()
	owner := guardedPostgresReleaseConnection(t, db.postgresMigration)
	runtime := guardedPostgresReleaseConnection(t, db.postgres)
	type identity struct{ database, role string }
	who := func(conn *sql.DB) identity {
		t.Helper()
		var id identity
		if err := conn.QueryRowContext(ctx, "SELECT current_database(), current_user").Scan(&id.database, &id.role); err != nil {
			t.Fatal(err)
		}
		return id
	}
	migrator, application := who(owner), who(runtime)
	if migrator.database != application.database || migrator.role == application.role {
		t.Fatal("release fixture requires distinct roles in the same database")
	}

	admin := func(action string) (executionstorage.Audit, error) {
		var output bytes.Buffer
		err := db.administer(ctx, action, &output)
		var audit executionstorage.Audit
		if decodeErr := json.Unmarshal(output.Bytes(), &audit); decodeErr != nil {
			return audit, errors.Join(err, decodeErr)
		}
		return audit, err
	}
	rejectStartup := func(config executionDatabase, want string) {
		t.Helper()
		store, err := config.open(ctx)
		if store != nil {
			store.Close()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected startup refusal containing %q, got %v", want, err)
		}
	}
	execute := func(statement string, args ...any) {
		t.Helper()
		if _, err := owner.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	ledgerAbsent := func() {
		t.Helper()
		var present bool
		if err := owner.QueryRowContext(ctx, `SELECT to_regnamespace('mantis_execution') IS NOT NULL`).Scan(&present); err != nil || present {
			t.Fatalf("expected schema rollback or an unused fixture, exists=%v (%v)", present, err)
		}
	}
	ledgerAbsent()
	status, err := admin("status")
	if err != nil || status.Driver != "postgres" || status.Version != 0 || len(status.Pending) != releaseVersion || status.TargetVersion != releaseVersion {
		t.Fatalf("invalid empty schema audit: %+v (%v)", status, err)
	}
	rejectStartup(db, "schema version 0")
	if _, err := admin("upgrade"); err == nil || !strings.Contains(err.Error(), "requires an initialized schema") {
		t.Fatalf("upgrade did not reject an empty schema: %v", err)
	}
	ledgerAbsent()

	verificationError := errors.New("test catalog verification failure")
	if _, err := executionstorage.ApplyPostgres(ctx, owner, true, func(context.Context, *sql.Tx) error { return verificationError }); !errors.Is(err, verificationError) {
		t.Fatalf("failed release was not reported: %v", err)
	}
	ledgerAbsent()

	type report struct {
		audit executionstorage.Audit
		err   error
	}
	start := make(chan struct{})
	results := make(chan report, 2)
	for range 2 {
		go func() {
			<-start
			audit, err := admin("init")
			results <- report{audit, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || !reflect.DeepEqual(first.audit, second.audit) ||
		first.audit.Version != status.TargetVersion || len(first.audit.History) != status.TargetVersion {
		t.Fatalf("concurrent initialization disagreement: %+v and %+v", first, second)
	}
	for _, step := range first.audit.History {
		if step.BatchID == "" || step.BatchID != first.audit.History[0].BatchID || step.Applied == "" {
			t.Fatalf("missing atomic batch evidence: %+v", step)
		}
	}
	rejectStartup(db, "permission denied")
	wrongRole := db
	wrongRole.postgres = db.postgresMigration
	rejectStartup(wrongRole, "separate migration role")
	role := pgx.Identifier{application.role}.Sanitize()
	execute(`BEGIN;
		GRANT USAGE ON SCHEMA mantis_execution TO ` + role + `;
		GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mantis_execution TO ` + role + `;
		GRANT USAGE ON ALL SEQUENCES IN SCHEMA mantis_execution TO ` + role + `;
		REVOKE INSERT, UPDATE, DELETE ON mantis_execution.mantis_execution_schema_history FROM ` + role + `;
		REVOKE ALL ON mantis_execution.execution_migration_batches FROM ` + role + `;
		REVOKE ALL ON mantis_execution.execution_migration_cutover FROM ` + role + `;
		GRANT EXECUTE ON FUNCTION mantis_execution.execution_migration_runtime_allowed() TO ` + role + `;
		COMMIT;`)
	for _, statement := range postgresFailureFixtureRuntimeGrants(role) {
		execute(statement)
	}
	store, err := db.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	account, err := store.CreateLocalAccount("release-owner", "release-test-password", true)
	store.Close()
	if err != nil || account.ID <= 0 {
		t.Fatalf("runtime role could not allocate identity and persist credentials: %v", err)
	}
	if _, err := runtime.ExecContext(ctx, `UPDATE mantis_execution_schema_history SET batch_id = 'unexpected' WHERE version = 1`); err == nil {
		t.Fatal("runtime role modified the release ledger")
	}
	if _, err := runtime.ExecContext(ctx, `CREATE TABLE mantis_execution.unexpected (id bigint)`); err == nil {
		t.Fatal("runtime role modified the schema")
	}
	if repeated, err := admin("upgrade"); err != nil || !reflect.DeepEqual(repeated, first.audit) {
		t.Fatalf("repeat upgrade changed history: %+v (%v)", repeated, err)
	}

	execute(`UPDATE mantis_execution_schema_history SET sha256 = repeat('0', 64) WHERE version = 1`)
	rejectStartup(db, "audit failed at version 1")
	execute(`UPDATE mantis_execution_schema_history SET sha256 = $1 WHERE version = 1`, first.audit.History[0].SHA256)
	execute(`UPDATE mantis_execution_schema_history SET version = 99 WHERE version = $1`, first.audit.Version)
	rejectStartup(db, "audit failed at version 99")
	execute(`UPDATE mantis_execution_schema_history SET version = $1 WHERE version = 99`, first.audit.Version)
	execute(`DROP INDEX mantis_execution.idx_runs_workflow_updated`)
	rejectStartup(db, "incompatible index idx_runs_workflow_updated")
	execute(`CREATE INDEX idx_runs_workflow_updated ON mantis_execution.runs (workflow_id)`)
	if recovered, err := admin("status"); err != nil || !reflect.DeepEqual(recovered, first.audit) {
		t.Fatalf("restored schema did not match release history: %+v (%v)", recovered, err)
	}
	execute(`ALTER TABLE mantis_execution.issue_dispatch_attempts RENAME TO hidden_issue_dispatch_attempts`)
	rejectStartup(db, "missing issue_dispatch_attempts.task_id")
	execute(`ALTER TABLE mantis_execution.hidden_issue_dispatch_attempts RENAME TO issue_dispatch_attempts`)
	execute(`ALTER TABLE mantis_execution.issue_dispatch_attempts ALTER COLUMN reservation TYPE text USING reservation::text`)
	rejectStartup(db, "incompatible issue_dispatch_attempts.reservation type")
	execute(`ALTER TABLE mantis_execution.issue_dispatch_attempts ALTER COLUMN reservation TYPE jsonb USING reservation::jsonb`)
	execute(`ALTER TABLE mantis_execution.issue_dispatch_attempts ALTER COLUMN reason DROP NOT NULL`)
	rejectStartup(db, "requires issue_dispatch_attempts.reason to be NOT NULL")
	execute(`ALTER TABLE mantis_execution.issue_dispatch_attempts ALTER COLUMN reason SET NOT NULL`)
	execute(`ALTER TABLE mantis_execution.issue_dispatch_attempts DROP CONSTRAINT issue_dispatch_attempts_pkey, ADD PRIMARY KEY (generation, task_id)`)
	rejectStartup(db, "incompatible primary key for issue_dispatch_attempts")
	execute(`ALTER TABLE mantis_execution.issue_dispatch_attempts DROP CONSTRAINT issue_dispatch_attempts_pkey, ADD PRIMARY KEY (task_id, generation)`)
	execute(`DROP INDEX mantis_execution.idx_issue_dispatch_attempts_issue_sequence`)
	rejectStartup(db, "incompatible index idx_issue_dispatch_attempts_issue_sequence")
	execute(`CREATE INDEX idx_issue_dispatch_attempts_issue_sequence ON mantis_execution.issue_dispatch_attempts (issue_id, issue_sequence)`)
	execute(`REVOKE UPDATE ON mantis_execution.issue_dispatch_attempts FROM ` + role)
	rejectStartup(db, "runtime grants are incomplete for issue_dispatch_attempts")
	execute(`GRANT UPDATE ON mantis_execution.issue_dispatch_attempts TO ` + role)

	execute(`DROP INDEX mantis_execution.idx_execution_inbox_failed_node;
		CREATE INDEX idx_execution_inbox_failed_node ON mantis_execution.run_nodes
			(run_id COLLATE "C", node_id COLLATE "C" DESC) WHERE status = 'failed';`)
	rejectStartup(db, "idx_execution_inbox_failed_node differs from the required ordered seek")
	execute(`DROP INDEX mantis_execution.idx_execution_inbox_failed_node;
		CREATE INDEX idx_execution_inbox_failed_node ON mantis_execution.run_nodes
			(run_id COLLATE "C", node_id COLLATE "C") WHERE status = 'failed';`)

	execute(`ALTER TABLE mantis_execution.runs DISABLE TRIGGER execution_failure_run_update`)
	rejectStartup(db, "failure trigger execution_failure_run_update differs")
	execute(`ALTER TABLE mantis_execution.runs ENABLE TRIGGER execution_failure_run_update`)
	execute(`GRANT UPDATE ON mantis_execution.execution_run_failure_acknowledgements TO ` + role)
	rejectStartup(db, "append-only failure acknowledgements")
	execute(`REVOKE UPDATE ON mantis_execution.execution_run_failure_acknowledgements FROM ` + role)
	if _, err := runtime.ExecContext(ctx, `UPDATE mantis_execution.execution_run_failure_episodes SET failure_id = NULL`); err == nil {
		t.Fatal("runtime role modified the current failure episode directly")
	}
	if _, err := runtime.ExecContext(ctx, `DELETE FROM mantis_execution.execution_run_failure_acknowledgements`); err == nil {
		t.Fatal("runtime role deleted failure acknowledgement history")
	}

	// Reconstruct the released v4 catalog and insert a v4-format receipt.
	// The explicit upgrade must retain it with absent source provenance.
	execute(`BEGIN;
		DROP FUNCTION mantis_execution.execution_migration_runtime_allowed();
		DROP TABLE mantis_execution.execution_migration_cutover;
		DROP TABLE mantis_execution.issue_dispatch_attempts;
		DROP TRIGGER execution_failure_run_insert ON mantis_execution.runs;
		DROP TRIGGER execution_failure_run_update ON mantis_execution.runs;
		DROP TRIGGER execution_failure_run_delete ON mantis_execution.runs;
		DROP TRIGGER execution_failure_node_insert ON mantis_execution.run_nodes;
		DROP TRIGGER execution_failure_node_update ON mantis_execution.run_nodes;
		DROP TRIGGER execution_failure_node_delete ON mantis_execution.run_nodes;
		DROP FUNCTION mantis_execution.execution_record_run_failure_episode(), mantis_execution.execution_record_failed_node_change(),
			mantis_execution.execution_lock_run_failure_episode(text);
		DROP TABLE mantis_execution.execution_run_failure_episodes, mantis_execution.execution_run_failure_acknowledgements;
		DROP INDEX mantis_execution.idx_execution_inbox_direct, mantis_execution.idx_execution_inbox_legacy,
			mantis_execution.idx_execution_inbox_issue_scope, mantis_execution.idx_execution_inbox_approval_node,
			mantis_execution.idx_execution_inbox_failed_node;
		DROP FUNCTION mantis_execution.execution_inbox_run_project(jsonb), mantis_execution.execution_inbox_run_issue(jsonb),
			mantis_execution.execution_inbox_issue_project(text,jsonb), mantis_execution.execution_inbox_run_candidate(text,text);
		INSERT INTO mantis_execution.runs(id,status,revision,execution_generation,execution_context,created_at,updated_at)
			VALUES ('pre-inbox-run','failed',12,4,'{"projectId":" legacy-fixture "}'::jsonb,clock_timestamp(),clock_timestamp());
		ALTER TABLE mantis_execution.execution_migration_batches
			DROP COLUMN source_identity_sha256, DROP COLUMN anchor_sha256;
		DELETE FROM mantis_execution.mantis_execution_schema_history WHERE version >= 5;
		INSERT INTO mantis_execution.execution_migration_batches
			(batch_id, project_id, source_sha256, target_sha256, dispatch_sha256, counts, run_ids, completed_at)
			VALUES ('v4-preserve-batch','v4-preserve-project', repeat('a', 64), repeat('b', 64), repeat('c', 64),
			'{}', '[]', '2026-12-01 09:00:00+00');
		COMMIT;`)
	old, err := admin("status")
	if err != nil || old.Version != 4 || old.TargetVersion != releaseVersion || len(old.Pending) != 4 ||
		old.Pending[0].Filename != "005_execution_migration_cutover.sql" || old.Pending[1].Filename != "006_issue_dispatch_attempts.sql" ||
		old.Pending[2].Filename != "007_run_action_inbox.sql" || old.Pending[3].Filename != "008_run_failure_acknowledgements.sql" ||
		!reflect.DeepEqual(old.History, first.audit.History[:4]) {
		t.Fatalf("expected the audited v4 catalog and four explicit upgrade steps: %+v (%v)", old, err)
	}
	rejectStartup(db, "schema version 4, need 8")
	upgraded, err := admin("upgrade")
	if err != nil || upgraded.Version != releaseVersion || len(upgraded.Pending) != 0 || len(upgraded.History) != releaseVersion ||
		!reflect.DeepEqual(upgraded.History[:4], old.History) || upgraded.History[4].BatchID == old.History[3].BatchID ||
		upgraded.History[5].BatchID != upgraded.History[4].BatchID || upgraded.History[6].BatchID != upgraded.History[4].BatchID ||
		upgraded.History[7].BatchID != upgraded.History[4].BatchID {
		t.Fatalf("v4 to v8 upgrade changed old history or lost the new release receipts: %+v (%v)", upgraded, err)
	}
	var preservedRunProject string
	if err := runtime.QueryRowContext(ctx, `SELECT mantis_execution.execution_inbox_run_project(execution_context)
		FROM mantis_execution.runs WHERE id='pre-inbox-run' AND status='failed'`).Scan(&preservedRunProject); err != nil ||
		preservedRunProject != "legacy-fixture" {
		t.Fatalf("pre-inbox Run was changed or lost its effective project: %q (%v)", preservedRunProject, err)
	}
	var backfilled bool
	if err := owner.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM mantis_execution.execution_run_failure_episodes
		WHERE run_id = 'pre-inbox-run' AND execution_generation = 4 AND failure_id ~ '^[0-9a-f]{32}$'
	)`).Scan(&backfilled); err != nil || !backfilled {
		t.Fatalf("pre-inbox failed Run lacks its backfilled episode: %v", err)
	}
	var oldReceiptPreserved bool
	if err := owner.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mantis_execution.execution_migration_batches
		WHERE batch_id = 'v4-preserve-batch' AND project_id = 'v4-preserve-project' AND source_sha256 = repeat('a',64)
		AND target_sha256 = repeat('b',64) AND dispatch_sha256 = repeat('c',64) AND counts = '{}'::jsonb AND run_ids = '[]'::jsonb
		AND completed_at = '2026-12-01 09:00:00+00' AND source_identity_sha256 IS NULL AND anchor_sha256 IS NULL)`).
		Scan(&oldReceiptPreserved); err != nil || !oldReceiptPreserved {
		t.Fatalf("legacy v4 receipt changed during upgrade: %v", err)
	}
	var accountID int64
	if err := runtime.QueryRowContext(ctx, `SELECT id FROM mantis_execution.users WHERE id = $1 AND login_name = 'release-owner'`, account.ID).
		Scan(&accountID); err != nil || accountID != account.ID {
		t.Fatalf("v4 runtime account was changed by the v8 release: %v", err)
	}
	var hasReceiptAccess bool
	if err := runtime.QueryRowContext(ctx, `SELECT has_table_privilege('mantis_execution.execution_migration_batches',
		'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')`).Scan(&hasReceiptAccess); err != nil || hasReceiptAccess {
		t.Fatalf("the v4 runtime gained operator receipt access on upgrade: %v", err)
	}
	execute(`GRANT EXECUTE ON FUNCTION mantis_execution.execution_migration_runtime_allowed() TO ` + role)
	rejectStartup(db, "runtime is fenced pending an authorized migration cutover")
	execute(`DELETE FROM mantis_execution.execution_migration_batches WHERE batch_id = 'v4-preserve-batch'`)
	rejectStartup(db, "runtime grants are incomplete for issue_dispatch_attempts")
	execute(`GRANT SELECT, INSERT, UPDATE ON mantis_execution.issue_dispatch_attempts TO ` + role)
	execute(`GRANT SELECT ON mantis_execution.execution_run_failure_episodes TO ` + role)
	execute(`GRANT SELECT, INSERT ON mantis_execution.execution_run_failure_acknowledgements TO ` + role)
	for _, statement := range postgresFailureFixtureRuntimeGrants(role) {
		execute(statement)
	}
	store, err = db.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	store.Close()
}

func postgresFailureFixtureRuntimeGrants(role string) []string {
	return []string{
		"REVOKE INSERT, UPDATE, DELETE ON mantis_execution.execution_run_failure_episodes FROM " + role,
		"REVOKE UPDATE, DELETE ON mantis_execution.execution_run_failure_acknowledgements FROM " + role,
		"GRANT EXECUTE ON FUNCTION mantis_execution.execution_lock_run_failure_episode(text) TO " + role,
	}
}

func guardedPostgresReleaseConnection(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/mantis_test_") || target.Path != "/"+path.Base(target.Path) {
		t.Fatal("PostgreSQL release tests require loopback mantis_test_* databases")
	}
	options, err := url.ParseQuery(target.RawQuery)
	if err != nil || len(options) != 2 || len(options["sslmode"]) != 1 || options.Get("sslmode") != "verify-full" ||
		len(options["sslrootcert"]) != 1 || options.Get("sslrootcert") == "" {
		t.Fatal("PostgreSQL release tests require verified TLS")
	}
	conn, err := executionstorage.ConnectPostgres(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	var loopback bool
	var database string
	if err := conn.QueryRowContext(t.Context(), `SELECT inet_server_addr() = '127.0.0.1'::inet, current_database()`).Scan(&loopback, &database); err != nil || !loopback || database != path.Base(target.Path) {
		t.Fatalf("unexpected PostgreSQL fixture connection: %v", err)
	}
	return conn
}
