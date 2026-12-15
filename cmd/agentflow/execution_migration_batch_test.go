// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestMigrationBatchRequiresExplicitIdentityAndStagingCredentials(t *testing.T) {
	base := executionDatabase{driver: "mysql", migrationProject: "scope", migrationBatch: "batch-1", migrationSourceSHA: strings.Repeat("a", 64)}
	for _, tc := range []struct {
		name, action, want string
		change             func(*executionDatabase)
	}{
		{"source driver", migrationStageAction, "-db-driver mysql", func(db *executionDatabase) { db.driver = "postgres" }},
		{"project", migrationStageAction, "exact project ID", func(db *executionDatabase) { db.migrationProject = "" }},
		{"batch", migrationStageAction, "-db-migration-batch", func(db *executionDatabase) { db.migrationBatch = "../scope" }},
		{"digest", migrationVerifyAction, "-db-migration-source-sha256", func(db *executionDatabase) { db.migrationSourceSHA = strings.Repeat("A", 64) }},
		{"qualified target", migrationStageAction, "MANTIS_EXECUTION_POSTGRES_STAGING_DSN", func(db *executionDatabase) {
			db.postgres, db.postgresMigration = "runtime-only", "installer-only"
		}},
		{"unrelated action", "status", "require -db-action migration-stage or migration-verify", func(*executionDatabase) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := base
			tc.change(&db)
			var out bytes.Buffer
			err := db.administer(t.Context(), tc.action, &out)
			if err == nil || !strings.Contains(err.Error(), tc.want) || out.Len() != 0 {
				t.Fatalf("expected migration batch refusal matching %q without a receipt: %v", tc.want, err)
			}
		})
	}
}

func TestMySQLPostgresMigrationBatchRecovery(t *testing.T) {
	mysqlAdmin := os.Getenv("MANTIS_EXECUTION_TEST_BATCH_MYSQL_ADMIN_DSN")
	mysqlStage := os.Getenv("MANTIS_EXECUTION_TEST_BATCH_MYSQL_READER_DSN")
	pgAdmin := os.Getenv("MANTIS_EXECUTION_TEST_BATCH_POSTGRES_ADMIN_DSN")
	pgStage := os.Getenv("MANTIS_EXECUTION_TEST_BATCH_POSTGRES_STAGER_DSN")
	if mysqlAdmin == "" || mysqlStage == "" || pgAdmin == "" || pgStage == "" {
		t.Skip("requires separately disposable loopback MySQL and verified-TLS PostgreSQL batch fixtures")
	}
	ctx := t.Context()
	myTarget := guardedBatchMySQL(t, mysqlAdmin)
	myReader := guardedBatchMySQL(t, mysqlStage)
	defer myReader.Close()
	var adminDB, readerDB, adminUser, readerUser, adminServer, readerServer string
	if err := myTarget.QueryRowContext(ctx, "SELECT DATABASE(), CURRENT_USER(), @@server_uuid").Scan(&adminDB, &adminUser, &adminServer); err != nil {
		t.Fatal(err)
	}
	if err := myReader.QueryRowContext(ctx, "SELECT DATABASE(), CURRENT_USER(), @@server_uuid").Scan(&readerDB, &readerUser, &readerServer); err != nil {
		t.Fatal(err)
	}
	if adminDB != readerDB || adminUser == readerUser || adminServer != readerServer {
		t.Fatal("batch fixture requires distinct MySQL roles on the same test database")
	}
	var otherDatabases, tables int
	var mysqlReadOnly bool
	if err := myTarget.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM information_schema.SCHEMATA
		 WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys') AND SCHEMA_NAME <> DATABASE()),
		(SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()), @@GLOBAL.read_only OR @@GLOBAL.super_read_only`).
		Scan(&otherDatabases, &tables, &mysqlReadOnly); err != nil || otherDatabases != 0 || tables != 0 || mysqlReadOnly {
		t.Fatalf("batch fixture requires an empty, dedicated writable MySQL instance: %v", err)
	}

	target := guardedPostgresReleaseConnection(t, pgAdmin)
	stage := guardedPostgresReleaseConnection(t, pgStage)
	var targetDB, stageDB, targetRole, stageRole string
	var administrator, initialized bool
	if err := target.QueryRowContext(ctx, `SELECT current_database(), current_user, r.rolsuper,
		to_regnamespace('mantis_execution') IS NOT NULL FROM pg_catalog.pg_roles r WHERE r.rolname = current_user`).
		Scan(&targetDB, &targetRole, &administrator, &initialized); err != nil || !administrator || initialized {
		t.Fatalf("batch fixture requires a fresh PostgreSQL database and a test-only administrator: %v", err)
	}
	if err := stage.QueryRowContext(ctx, "SELECT current_database(), current_user").Scan(&stageDB, &stageRole); err != nil ||
		stageDB != targetDB || stageRole == targetRole {
		t.Fatalf("batch fixture requires a separate staging login on the same PostgreSQL database: %v", err)
	}
	stage.Close()
	openAdmin := func() *sql.DB { return guardedPostgresReleaseConnection(t, pgAdmin) }

	myExec := func(query string, args ...any) {
		t.Helper()
		if _, err := myTarget.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	pgExec := func(query string) {
		t.Helper()
		target := openAdmin()
		defer target.Close()
		if _, err := target.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	if err := (executionDatabase{driver: "mysql", mysql: mysqlAdmin}).administer(ctx, "init", io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := (executionDatabase{driver: "postgres", postgresMigration: pgAdmin}).administer(ctx, "init", io.Discard); err != nil {
		t.Fatal(err)
	}
	stageName := pgx.Identifier{stageRole}.Sanitize()
	dbName := pgx.Identifier{targetDB}.Sanitize()
	for _, statement := range []string{
		"GRANT USAGE ON SCHEMA mantis_execution TO " + stageName,
		"GRANT SELECT ON ALL TABLES IN SCHEMA mantis_execution TO " + stageName,
		"GRANT INSERT ON mantis_execution.execution_migration_batches TO " + stageName,
		"GRANT SELECT, UPDATE ON mantis_execution.definition_revisions, mantis_execution.generic_templates, mantis_execution.issues, mantis_execution.project_members, mantis_execution.projects, mantis_execution.run_evals, mantis_execution.run_previews, mantis_execution.run_workspace_checkpoint_chunks, mantis_execution.run_workspace_checkpoints, mantis_execution.runner_tasks, mantis_execution.users, mantis_execution.workflows TO " + stageName,
		"GRANT SELECT, UPDATE, INSERT ON mantis_execution.runs, mantis_execution.run_artifacts, mantis_execution.run_artifact_blobs, mantis_execution.run_artifact_blob_chunks, mantis_execution.run_dispatch_keys, mantis_execution.run_events, mantis_execution.run_logs, mantis_execution.run_nodes, mantis_execution.run_telemetry TO " + stageName,
		"GRANT CONNECT ON DATABASE " + dbName + " TO " + stageName,
	} {
		pgExec(statement)
	}
	artifactChunks := seedPostgresMigrationBatchFixture(t, myExec, target)
	target.Close()
	assertBatchFixtureReaderPermissions(t, myReader, pgStage)

	config := executionDatabase{driver: "mysql", mysql: mysqlStage, postgres: pgStage, postgresStaging: pgStage,
		migrationProject: "batch-fixture-project"}
	var out bytes.Buffer
	if err := config.administer(ctx, migrationPlanAction, &out); err != nil {
		t.Fatal(err)
	}
	var plan executionstorage.MySQLPostgresMigrationPlan
	if err := json.Unmarshal(out.Bytes(), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.Counts.PresentDispatches != 1 || plan.Counts.SealedDispatches != 1 || plan.Counts.DeletedDispatches != 1 ||
		plan.Counts.Logs != 1 || plan.Counts.Artifacts != 2 {
		t.Fatalf("batch fixture did not produce its planned source row counts: %+v", plan.Counts)
	}
	config.migrationBatch, config.migrationSourceSHA = "batch-fixture-1", plan.SourceSHA256
	reject := func(db executionDatabase, action, want string) {
		t.Helper()
		var output bytes.Buffer
		err := db.administer(ctx, action, &output)
		if err == nil || !strings.Contains(err.Error(), want) || output.Len() != 0 {
			t.Fatalf("expected refusal matching %q without a batch receipt: %v", want, err)
		}
	}
	assertUnstaged := func() {
		t.Helper()
		admin := openAdmin()
		defer admin.Close()
		var runs, keys, logs, artifacts, blobs, chunks, batches int
		err := admin.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM mantis_execution.runs),
			(SELECT count(*) FROM mantis_execution.run_dispatch_keys), (SELECT count(*) FROM mantis_execution.run_logs),
			(SELECT count(*) FROM mantis_execution.run_artifacts), (SELECT count(*) FROM mantis_execution.run_artifact_blobs),
			(SELECT count(*) FROM mantis_execution.run_artifact_blob_chunks), (SELECT count(*) FROM mantis_execution.execution_migration_batches)`).
			Scan(&runs, &keys, &logs, &artifacts, &blobs, &chunks, &batches)
		if err != nil || runs+keys+logs+artifacts+blobs+chunks+batches != 0 {
			t.Fatalf("failed staging leaked target rows: %d/%d/%d/%d/%d/%d/%d %v", runs, keys, logs, artifacts, blobs, chunks, batches, err)
		}
	}
	reject(config, migrationVerifyAction, "no committed receipt")
	reject(config, migrationStageAction, "CONNECT revoked")
	pgExec("REVOKE CONNECT ON DATABASE " + dbName + " FROM PUBLIC")
	reject(config, migrationStageAction, "MySQL super_read_only")
	myExec("SET GLOBAL super_read_only = ON")
	t.Cleanup(func() {
		if _, err := myTarget.Exec("SET GLOBAL read_only = OFF"); err != nil {
			t.Error("restore isolated MySQL fixture maintenance settings:", err)
		}
	})
	activeTarget := openAdmin()
	activeSession, err := activeTarget.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer activeSession.Close()
	var activePID int
	if err := activeSession.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&activePID); err != nil {
		t.Fatal(err)
	}
	observer := guardedPostgresReleaseConnection(t, pgStage)
	var maskedBackendType bool
	if err := observer.QueryRowContext(ctx, `SELECT backend_type IS NULL FROM pg_stat_activity
		WHERE datname = current_database() AND pid = $1`, activePID).Scan(&maskedBackendType); err != nil || !maskedBackendType {
		t.Fatalf("staging role must observe the existing session even when its type is masked: %v", err)
	}
	observer.Close()
	reject(config, migrationStageAction, "drained primary")
	activeSession.Close()
	activeTarget.Close()

	stale := config
	stale.migrationSourceSHA = strings.Repeat("0", 64)
	reject(stale, migrationStageAction, "source digest changed")
	assertUnstaged()

	// Reject the last insert, after all run and original dispatch rows have
	// been copied and checked, to exercise rollback late in the actual batch.
	pgExec("ALTER TABLE mantis_execution.execution_migration_batches ADD CONSTRAINT fixture_refuse_receipt CHECK (false) NOT VALID")
	reject(config, migrationStageAction, "insert durable PostgreSQL migration batch receipt")
	assertUnstaged()
	pgExec("ALTER TABLE mantis_execution.execution_migration_batches DROP CONSTRAINT fixture_refuse_receipt")

	if err := config.administer(ctx, migrationStageAction, auditShortWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("expected a lost command response after the durable commit: %v", err)
	}
	config.mysql = "unavailable source; exact retries must use the PostgreSQL receipt"
	read := func(action string) (executionstorage.MySQLPostgresMigrationBatchReceipt, string) {
		t.Helper()
		var output bytes.Buffer
		if err := config.administer(ctx, action, &output); err != nil {
			t.Fatal(err)
		}
		var receipt executionstorage.MySQLPostgresMigrationBatchReceipt
		if err := json.Unmarshal(output.Bytes(), &receipt); err != nil {
			t.Fatal(err)
		}
		return receipt, output.String()
	}
	staged, replay := read(migrationStageAction)
	verified, independent := read(migrationVerifyAction)
	if staged.BatchID != config.migrationBatch || staged.ProjectID != config.migrationProject ||
		staged.SourceSHA256 != plan.SourceSHA256 || len(staged.TargetSHA256) != 64 || len(staged.DispatchSHA256) != 64 ||
		staged.CompletedAt.IsZero() || staged.Counts != plan.Counts || staged.TargetActivation != "operator-controlled" ||
		staged != verified || replay != independent || strings.Contains(replay, "batch-private-native-proof") {
		t.Fatalf("exact retry and read-only verification did not return the same private batch receipt: %+v", staged)
	}
	changed := config
	changed.migrationBatch = "different-batch-same-project"
	reject(changed, migrationStageAction, "identity conflicts")
	changed = config
	changed.migrationProject = "different-project-same-batch"
	reject(changed, migrationStageAction, "identity conflicts")
	changed = config
	changed.migrationSourceSHA = strings.Repeat("0", 64)
	reject(changed, migrationVerifyAction, "identity conflicts")

	pgExec(`UPDATE mantis_execution.run_logs SET payload = jsonb_set(payload, '{message}', '"different message"')
		WHERE run_id = 'batch-fixture-root'`)
	reject(config, migrationVerifyAction, "content differs")
	reject(config, migrationStageAction, "content differs")
	pgExec(`UPDATE mantis_execution.run_logs SET payload = jsonb_set(payload, '{message}', '"batch-private-native-proof"')
		WHERE run_id = 'batch-fixture-root'`)
	pgExec(`UPDATE mantis_execution.run_dispatch_keys SET fingerprint = repeat('a', 64)
		WHERE project_id = 'batch-fixture-project' AND dispatch_key = 'batch_original'`)
	reject(config, migrationVerifyAction, "dispatch identities")
	pgExec(`UPDATE mantis_execution.run_dispatch_keys SET fingerprint = repeat('e', 64)
		WHERE project_id = 'batch-fixture-project' AND dispatch_key = 'batch_original'`)
	assertBatchArtifactChunks(t, openAdmin, artifactChunks)
	setBatchArtifactByte(t, openAdmin, artifactChunks[1], artifactChunks[1][1]^0xff)
	reject(config, migrationVerifyAction, "content differs")
	reject(config, migrationStageAction, "content differs")
	setBatchArtifactByte(t, openAdmin, artifactChunks[1], artifactChunks[1][1])
	if _, restored := read(migrationVerifyAction); restored != independent {
		t.Fatal("restoring exact target state must reproduce the original receipt")
	}

	pgExec("REVOKE INSERT, UPDATE ON ALL TABLES IN SCHEMA mantis_execution FROM " + stageName)
	reader := guardedPostgresReleaseConnection(t, pgStage)
	_, err = reader.ExecContext(ctx, "UPDATE mantis_execution.runs SET status = status WHERE FALSE")
	reader.Close()
	var denied *pgconn.PgError
	if !errors.As(err, &denied) || denied.Code != "42501" {
		t.Fatalf("fixture verifier can still write to PostgreSQL: %v", err)
	}
	reject(config, migrationStageAction, "restricted receipt privileges")
	if _, readOnly := read(migrationVerifyAction); readOnly != independent {
		t.Fatal("SELECT-only PostgreSQL credentials must produce the same verification receipt")
	}
	t.Logf("staging rollback, lost acknowledgement recovery and target readback: %s", independent)
	if mode := os.Getenv("MANTIS_EXECUTION_TEST_BATCH_CUTOVER_MODE"); mode != "" {
		t.Run("cutover_"+mode, func(t *testing.T) {
			testMySQLPostgresMigrationCutover(t, mode, myTarget, mysqlStage, config, pgAdmin, stageRole)
		})
	}
}

func assertBatchArtifactChunks(t *testing.T, openAdmin func() *sql.DB, expected [][]byte) {
	t.Helper()
	admin := openAdmin()
	defer admin.Close()
	rows, err := admin.QueryContext(t.Context(), `SELECT sequence, data FROM mantis_execution.run_artifact_blob_chunks
		WHERE run_id = 'batch-fixture-root' AND blob_id = 'batch-fixture-blob' ORDER BY sequence`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var sequence int
		var data []byte
		if err := rows.Scan(&sequence, &data); err != nil || seen >= len(expected) || sequence != seen || !bytes.Equal(data, expected[seen]) {
			t.Fatalf("PostgreSQL did not preserve original artifact chunk %d: %v", seen, err)
		}
		seen++
	}
	if err := rows.Err(); err != nil || seen != len(expected) {
		t.Fatalf("expected %d copied binary chunks, got %d: %v", len(expected), seen, err)
	}
}

func setBatchArtifactByte(t *testing.T, openAdmin func() *sql.DB, original []byte, replacement byte) {
	t.Helper()
	admin := openAdmin()
	defer admin.Close()
	var actual []byte
	err := admin.QueryRowContext(t.Context(), `UPDATE mantis_execution.run_artifact_blob_chunks
		SET data = set_byte(data, 1, $1) WHERE run_id = 'batch-fixture-root' AND blob_id = 'batch-fixture-blob' AND sequence = 1
		RETURNING data`, int(replacement)).Scan(&actual)
	expected := bytes.Clone(original)
	expected[1] = replacement
	if err != nil || !bytes.Equal(actual, expected) {
		t.Fatalf("expected a single byte replacement in the last copied chunk: %v", err)
	}
}

func guardedBatchMySQL(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid migration batch MySQL fixture DSN")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || host != "127.0.0.1" || config.Net != "tcp" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("migration batch requires a test-only loopback MySQL fixture")
	}
	connection, err := executionstorage.ConnectMySQL(t.Context(), dsn, false)
	if err != nil {
		t.Fatal("connect migration batch MySQL fixture")
	}
	t.Cleanup(func() { connection.Close() })
	return connection
}

func assertBatchFixtureReaderPermissions(t *testing.T, source *sql.DB, stageDSN string) {
	t.Helper()
	_, err := source.ExecContext(t.Context(), "UPDATE runs SET status = status WHERE 1=0")
	var forbidden *mysql.MySQLError
	if !errors.As(err, &forbidden) || forbidden.Number != 1142 && forbidden.Number != 1143 {
		t.Fatal("migration batch fixture requires a MySQL source reader without DML")
	}
	stage := guardedPostgresReleaseConnection(t, stageDSN)
	defer stage.Close()
	var selectReceipt, insertReceipt, changeReceipt bool
	if err := stage.QueryRowContext(t.Context(), `SELECT has_table_privilege('mantis_execution.execution_migration_batches', 'SELECT'),
		has_table_privilege('mantis_execution.execution_migration_batches', 'INSERT'),
		has_table_privilege('mantis_execution.execution_migration_batches', 'UPDATE,DELETE,TRUNCATE,TRIGGER')`).
		Scan(&selectReceipt, &insertReceipt, &changeReceipt); err != nil || !selectReceipt || !insertReceipt || changeReceipt {
		t.Fatalf("migration batch fixture requires append-only PostgreSQL receipt permissions: %v", err)
	}
}

func seedPostgresMigrationBatchFixture(t *testing.T, myExec func(string, ...any), target *sql.DB) [][]byte {
	t.Helper()
	pgExec := func(query string, args ...any) {
		t.Helper()
		if _, err := target.ExecContext(t.Context(), query, args...); err != nil {
			t.Fatal(err)
		}
	}
	const frozen = `{"id":"batch-workflow","projectId":"batch-fixture-project","version":1,"revision":1,"status":"published","nodes":[{"id":"review","type":"approval"}]}`
	const head = `{"id":"batch-workflow","projectId":"batch-fixture-project","version":2,"revision":2,"status":"published","nodes":[{"id":"review","type":"approval"}]}`
	const revision = `{"id":"batch-revision","kind":"workflow","entityId":"batch-workflow","version":1,"revision":1,"payload":` + frozen + `}`
	const project = `{"id":"batch-fixture-project","workflowId":"batch-workflow"}`
	myExec("INSERT INTO users (id, login_name) VALUES (41, 'batch-fixture-writer')")
	myExec("INSERT INTO projects (id, owner_user_id, payload) VALUES ('batch-fixture-project', 41, ?)", project)
	myExec(`INSERT INTO issues (id, project_id, payload) VALUES ('batch-fixture-issue', 'batch-fixture-project', '{}')`)
	myExec("INSERT INTO workflows (id, version, revision, status, payload) VALUES ('batch-workflow', 2, 2, 'published', ?)", head)
	myExec(`INSERT INTO definition_revisions (id, kind, entity_id, version, revision, payload)
		VALUES ('batch-revision', 'workflow', 'batch-workflow', 1, 1, ?)`, revision)
	myExec(`INSERT INTO runs (id, workflow_id, status, admission_state, revision, snapshot, execution_context, log_sequence, created_at, updated_at)
		VALUES ('batch-fixture-root', 'batch-workflow', 'succeeded', 'released', 5, ?,
		'{"projectId":"batch-fixture-project","issueId":"batch-fixture-issue","responsibleUserId":41}', 7, '2026-11-02 01:10:01.123', '2026-11-02 02:15:02.450')`, frozen)
	myExec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload)
		VALUES ('batch-fixture-root', 'review', 'succeeded', 1, '{"nodeId":"review","status":"succeeded","attempt":1}')`)
	myExec(`INSERT INTO run_logs (run_id, seq, payload)
		VALUES ('batch-fixture-root', 3, '{"id":"batch-log","sequence":3,"message":"batch-private-native-proof","context":{"runId":"batch-fixture-root","nodeId":"review"}}')`)
	myExec(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, name, path, media_type, blob_id, content)
		VALUES ('batch-artifact', 'batch-fixture-root', 'review', 1, 'proof', 'proof.txt', 'text/plain', '', 'batch-private-native-proof')`)
	first := bytes.Repeat([]byte{0x00, 0xa1, 0xff, 0x24}, runstore.ArtifactChunkBytes/4)
	last := []byte{0xfb, 0x31, 0x00, 0xe2, 0x33}
	chunks := [][]byte{first, last}
	digest := sha256.New()
	for _, chunk := range chunks {
		_, _ = digest.Write(chunk)
	}
	size, checksum := len(first)+len(last), hex.EncodeToString(digest.Sum(nil))
	myExec(`INSERT INTO run_artifact_blobs (run_id, id, size, digest) VALUES ('batch-fixture-root', 'batch-fixture-blob', ?, ?)`, size, checksum)
	for sequence, chunk := range chunks {
		myExec(`INSERT INTO run_artifact_blob_chunks (run_id, blob_id, sequence, data)
			VALUES ('batch-fixture-root', 'batch-fixture-blob', ?, ?)`, sequence, chunk)
	}
	myExec(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, name, path, media_type, size_bytes, sha256, blob_id, content)
		VALUES ('batch-binary-artifact', 'batch-fixture-root', 'review', 1, 'binary', 'proof.bin', 'application/octet-stream',
			?, ?, 'batch-fixture-blob', '')`, size, checksum)
	myExec(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at) VALUES
		('batch-fixture-project', 'batch_original', ?, 'batch-fixture-root', '2026-11-02 01:10:01.123'),
		('batch-fixture-project', 'batch_sealed', '', '', '2026-11-02 01:00:00.123'),
		('batch-fixture-project', 'batch_deleted', ?, 'batch-fixture-deleted-run', '2026-11-02 01:01:00.456')`,
		strings.Repeat("e", 64), strings.Repeat("d", 64))

	pgExec("INSERT INTO mantis_execution.users (id, login_name) VALUES (41, 'batch-fixture-writer')")
	pgExec("INSERT INTO mantis_execution.projects (id, owner_user_id, payload) VALUES ('batch-fixture-project', 41, $1::jsonb)", project)
	pgExec(`INSERT INTO mantis_execution.issues (id, project_id, payload) VALUES ('batch-fixture-issue', 'batch-fixture-project', '{}'::jsonb)`)
	pgExec("INSERT INTO mantis_execution.workflows (id, version, revision, status, payload) VALUES ('batch-workflow', 2, 2, 'published', $1::jsonb)", head)
	pgExec(`INSERT INTO mantis_execution.definition_revisions (id, kind, entity_id, version, revision, payload)
		VALUES ('batch-revision', 'workflow', 'batch-workflow', 1, 1, $1::jsonb)`, revision)
	return chunks
}
