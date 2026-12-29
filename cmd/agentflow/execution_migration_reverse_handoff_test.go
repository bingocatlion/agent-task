// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	handoffFixtureJournal     = "execution_reverse_handoff"
	handoffFixtureOperator    = "reverse_e2e_handoff@%"
	handoffFixtureRuntime     = "reverse_e2e_runtime@%"
	handoffFixtureInstanceID  = "fixture-reverse-candidate-worker"
	handoffFixtureAuthorize   = "migration-reverse-authorize"
	handoffFixtureAbort       = "migration-reverse-abort"
	handoffFixtureUnavailable = "isolated-handoff-source-unavailable"
)

func testPostgresMySQLReverseHandoff(t *testing.T, originalAdmin *sql.DB, originalDSN, pgReaderDSN, pgRuntimeDSN string,
	pgExecAdmin func(string, ...any), fixture reverseCandidateFixture, intent executionstorage.MySQLReverseCandidateIntent,
	verified []byte, mode, binary string, postgresAbandonment *issuestore.DispatchReservationAbandonReceipt,
) {
	t.Helper()
	if mode != "authorize" && mode != "abort" {
		t.Fatal("set reverse handoff fixture mode to authorize or abort on fresh disposable stores")
	}
	if binary != "" || postgresAbandonment == nil {
		if !filepath.IsAbs(binary) || filepath.Base(binary) != "mantis-execution" {
			t.Fatal("set reverse handoff fixture binary to the absolute path of the native mantis-execution build")
		}
		info, err := os.Stat(binary)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
			t.Fatal("requires an executable mantis-execution release binary")
		}
	}

	ctx := t.Context()
	for _, db := range []*sql.DB{originalAdmin, fixture.admin} {
		var version string
		if err := db.QueryRowContext(ctx, "SELECT SUBSTRING_INDEX(VERSION(), '-', 1)").Scan(&version); err != nil || version != "8.4.13" {
			t.Fatalf("requires MySQL 8.4.13 on both isolated fixture instances (found %s): %v", version, err)
		}
	}
	pgDatabase := guardReverseHandoffPostgres(t, pgReaderDSN, pgRuntimeDSN, intent.Forward.RuntimeRole)
	pgRole := pgx.Identifier{intent.Forward.RuntimeRole}.Sanitize()
	pgDBName := pgx.Identifier{pgDatabase}.Sanitize()
	projectID := intent.Forward.ProjectID
	var staged executionstorage.MySQLReverseCandidateReceipt
	if err := json.Unmarshal(verified, &staged); err != nil || !bytes.HasSuffix(verified, []byte("\n")) {
		t.Fatal("requires independently verified candidate stdout including the terminal newline")
	}
	verifiedSHA := fmt.Sprintf("%x", sha256.Sum256(verified))

	operatorDSN := prepareReverseHandoffCandidateFixture(t, fixture)
	workingDir := t.TempDir()
	// Make loadDotEnv stop in this disposable directory, even when the native
	// binary was built next to another configuration.
	if err := os.WriteFile(filepath.Join(workingDir, ".env"), nil, 0600); err != nil {
		t.Fatalf("isolate child configuration: %v", err)
	}
	sessionSecret := rand.Text()
	command := func(ctx context.Context, env []string, flags ...string) *exec.Cmd {
		t.Helper()
		var cmd *exec.Cmd
		if binary == "" {
			// Exercise the same compiled main in a separate process for CLI and
			// Worker, including the real runtime authorization gate and signal handling.
			args, err := json.Marshal(flags)
			if err != nil {
				t.Fatal(err)
			}
			cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMigrationCutoverProcess$")
			env = append(env, migrationCutoverHelper+"="+string(args))
		} else {
			cmd = exec.CommandContext(ctx, binary, flags...)
		}
		cmd.Dir = workingDir
		cmd.WaitDelay = 2 * time.Second
		cmd.Env = append([]string{"AGENTFLOW_SESSION_SECRET=" + sessionSecret, "AGENTFLOW_SCHEDULER_ENABLED=false", "AGENTFLOW_API_URL=http://127.0.0.1:1",
			"AGENTFLOW_DRAIN_TIMEOUT=2s", "AGENTFLOW_INSTANCE_ID=" + handoffFixtureInstanceID}, env...)
		return cmd
	}
	credentials := []string{operatorDSN, fixture.runtimeDSN, fixture.readerDSN, fixture.writerDSN, originalDSN, pgReaderDSN, pgRuntimeDSN}
	redactor := reverseHandoffFixtureRedactor(credentials)
	checkOutput := func(output ...[]byte) {
		t.Helper()
		for _, body := range output {
			for _, credential := range credentials {
				if bytes.Contains(body, []byte(credential)) {
					t.Fatal("reverse handoff CLI or Worker printed a fixture credential")
				}
			}
		}
	}
	workerCommand := func(ctx context.Context, genericDSN, runtimeDSN, candidateSHA, authorizationSHA string) *exec.Cmd {
		t.Helper()
		return command(ctx, []string{"AGENTFLOW_MYSQL_DSN=" + genericDSN,
			"MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_DSN=" + runtimeDSN,
			"MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_CANDIDATE_SHA256=" + candidateSHA,
			"MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_AUTHORIZATION_SHA256=" + authorizationSHA,
		}, "-db-driver=mysql", "-role=worker", "-addr=127.0.0.1:0", "-workspaces="+t.TempDir())
	}
	rejectWorker := func(genericDSN, runtimeDSN, candidateSHA, authorizationSHA, detail string) {
		t.Helper()
		attempt, cancel := context.WithTimeout(ctx, 12*time.Second)
		defer cancel()
		worker := workerCommand(attempt, genericDSN, runtimeDSN, candidateSHA, authorizationSHA)
		output, err := worker.CombinedOutput()
		checkOutput(output)
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || attempt.Err() != nil || (detail != "" && !strings.Contains(string(output), detail)) {
			t.Fatalf("marked candidate Worker should promptly refuse startup (%q): %v %s", detail, err, redactor.Replace(string(output)))
		}
		var count int
		if err := fixture.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM engine_instances WHERE instance_id = ?", handoffFixtureInstanceID).Scan(&count); err != nil || count != 0 {
			t.Fatalf("refused candidate Worker left %d heartbeat rows: %v", count, err)
		}
	}

	assertReverseHandoffRuntimeLocked(t, fixture)
	rejectWorker(fixture.readerDSN, "", "", "", "marked MySQL reverse candidate requires dedicated runtime credentials")
	rejectWorker(handoffFixtureUnavailable, fixture.readerDSN, staged.CandidateIdentitySHA256, strings.Repeat("f", 64), "")
	fixture.exec(t, "ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT LOCK")
	fixture.exec(t, "ALTER USER 'reverse_e2e_handoff'@'%' ACCOUNT UNLOCK")

	assertReverseHandoffPostgresFenced(t, pgReaderDSN, pgRuntimeDSN, intent.Forward.RuntimeRole, false)
	pgExecAdmin("REVOKE USAGE ON SCHEMA mantis_execution FROM " + pgRole)
	assertReverseHandoffPostgresFenced(t, pgReaderDSN, pgRuntimeDSN, intent.Forward.RuntimeRole, true)
	assertReverseOriginalStillFrozen(t, originalAdmin, projectID)

	decision := func(action, operationDSN, original, postgres string, extra ...string) ([]byte, string, error) {
		t.Helper()
		if operationDSN == operatorDSN {
			probe := openReverseCandidateFixture(t, operatorDSN)
			awaitReverseCandidateFixtureClients(t, probe)
			if err := probe.Close(); err != nil {
				t.Fatal("close handoff operator probe before CLI startup")
			}
		}
		attempt, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		flags := append(reverseCandidateCLIFlags(action, intent), "-db-reverse-candidate-handoff-account="+handoffFixtureOperator,
			"-db-reverse-candidate-runtime-account="+handoffFixtureRuntime, "-db-reverse-verified-receipt-sha256="+verifiedSHA)
		cmd := command(attempt, []string{"MANTIS_EXECUTION_MYSQL_REVERSE_HANDOFF_DSN=" + operationDSN,
			reverseMySQLSourceEnv + "=" + original, "MANTIS_EXECUTION_POSTGRES_REVERSE_DSN=" + postgres,
			"AGENTFLOW_MYSQL_DSN=" + handoffFixtureUnavailable, "MANTIS_EXECUTION_POSTGRES_DSN=" + handoffFixtureUnavailable,
		}, append(flags, extra...)...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		checkOutput(out, stderr.Bytes())
		if postgresAbandonment != nil {
			assertReverseIssueDispatchReceiptPrivacy(t, out)
		}
		if attempt.Err() != nil {
			t.Fatalf("%s did not complete within the isolated fixture deadline", action)
		}
		return out, stderr.String(), err
	}
	rejectDecision := func(action, operationDSN, original, postgres, detail string, extra ...string) {
		t.Helper()
		out, stderr, err := decision(action, operationDSN, original, postgres, extra...)
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || len(out) != 0 || (detail != "" && !strings.Contains(stderr, detail)) {
			t.Fatalf("%s should refuse without a receipt (%q): %v %s", action, detail, err, redactor.Replace(stderr))
		}
	}
	replay := func(action string, expected []byte) {
		t.Helper()
		for _, source := range []string{"", handoffFixtureUnavailable} {
			out, stderr, err := decision(action, operatorDSN, source, source)
			if err != nil || !bytes.Equal(out, expected) {
				t.Fatalf("%s did not replay the exact durable receipt without either source: %v %s", action, err, redactor.Replace(stderr))
			}
		}
	}
	readDecision := func(action, state string, authorized bool) []byte {
		t.Helper()
		out, stderr, err := decision(action, operatorDSN, originalDSN, pgReaderDSN)
		var receipt executionstorage.MySQLReverseHandoffReceipt
		if err != nil || json.Unmarshal(out, &receipt) != nil || !bytes.HasSuffix(out, []byte("\n")) ||
			receipt.State != state || receipt.RuntimeWriterAuthorized != authorized || receipt.CandidateIdentitySHA256 != staged.CandidateIdentitySHA256 ||
			receipt.VerifiedStageSHA256 != verifiedSHA || receipt.ReverseSourceSHA256 != intent.ReverseSHA256 || receipt.ForwardSourceSHA256 != intent.Forward.SourceSHA256 ||
			receipt.RuntimeAccount != handoffFixtureRuntime || receipt.DecidedAt.IsZero() {
			t.Fatalf("%s did not return its exact %s receipt: %v %s", action, state, err, redactor.Replace(stderr))
		}
		var sameDecision bool
		if err := fixture.admin.QueryRowContext(ctx, "SELECT receipt = CAST(? AS JSON) FROM "+handoffFixtureJournal+" WHERE slot = 1", strings.TrimSpace(string(out))).Scan(&sameDecision); err != nil || !sameDecision {
			t.Fatalf("%s stdout does not match the committed journal: %v", action, err)
		}
		return out
	}

	withoutNewline := fmt.Sprintf("%x", sha256.Sum256(bytes.TrimSuffix(verified, []byte("\n"))))
	rejectDecision(handoffFixtureAuthorize, operatorDSN, originalDSN, pgReaderDSN, "", "-db-reverse-verified-receipt-sha256="+withoutNewline)
	rejectDecision(handoffFixtureAuthorize, operatorDSN, originalDSN, pgReaderDSN, "", "-db-reverse-candidate-server-uuid=00000000-0000-0000-0000-000000000001")
	rejectDecision(handoffFixtureAuthorize, operatorDSN, originalDSN, pgReaderDSN, "", "-db-reverse-candidate-handoff-account=unexpected_handoff_operator@%")
	rejectDecision(handoffFixtureAuthorize, operatorDSN, originalDSN, pgReaderDSN, "", "-db-reverse-candidate-runtime-account=missing_runtime_account@%")
	rejectDecision(handoffFixtureAuthorize, fixture.readerDSN, originalDSN, pgReaderDSN, "")
	database := quoteReverseCandidateFixtureName(fixture.binding.Database)
	fixture.exec(t, "GRANT UPDATE ON "+database+".projects TO 'reverse_e2e_handoff'@'%'")
	rejectDecision(handoffFixtureAuthorize, operatorDSN, originalDSN, pgReaderDSN, "")
	fixture.exec(t, "REVOKE UPDATE ON "+database+".projects FROM 'reverse_e2e_handoff'@'%'")
	pgExecAdmin("GRANT USAGE ON SCHEMA mantis_execution TO " + pgRole)
	rejectDecision(handoffFixtureAuthorize, operatorDSN, originalDSN, pgReaderDSN, "")
	pgExecAdmin("REVOKE USAGE ON SCHEMA mantis_execution FROM " + pgRole)
	fixture.exec(t, "UPDATE run_logs SET payload = JSON_SET(payload, '$.message', 'drift before handoff') WHERE run_id = 'batch-fixture-root'")
	rejectDecision(handoffFixtureAuthorize, operatorDSN, originalDSN, pgReaderDSN, "")
	fixture.exec(t, "UPDATE run_logs SET payload = JSON_SET(payload, '$.message', 'batch-private-native-proof') WHERE run_id = 'batch-fixture-root'")
	if postgresAbandonment != nil {
		fixture.exec(t, `UPDATE issue_dispatch_attempts SET reason = 'changed before handoff'
			WHERE task_id = 'batch-fixture-abandoned-task' AND generation = 1`)
		rejectDecision(handoffFixtureAuthorize, operatorDSN, originalDSN, pgReaderDSN, "")
		fixture.exec(t, `UPDATE issue_dispatch_attempts SET reason = '`+batchIssueDispatchReason+`'
			WHERE task_id = 'batch-fixture-abandoned-task' AND generation = 1`)
	}

	var count int
	if err := fixture.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+handoffFixtureJournal).Scan(&count); err != nil || count != 0 {
		t.Fatalf("refused authorizations left %d handoff rows: %v", count, err)
	}
	assertReverseHandoffRuntimeLocked(t, fixture)

	if mode == "abort" {
		aborted := readDecision(handoffFixtureAbort, "aborted", false)
		replay(handoffFixtureAbort, aborted)
		rejectDecision(handoffFixtureAuthorize, operatorDSN, handoffFixtureUnavailable, handoffFixtureUnavailable, "")
		assertReverseHandoffRuntimeLocked(t, fixture)
		assertReverseHandoffPostgresFenced(t, pgReaderDSN, pgRuntimeDSN, intent.Forward.RuntimeRole, true)
		restoreReverseHandoffPostgresFixture(t, pgReaderDSN, pgRuntimeDSN, pgExecAdmin, pgRole, pgDBName, projectID, func() {
			assertReverseHandoffRuntimeLocked(t, fixture)
			assertReverseOriginalStillFrozen(t, originalAdmin, projectID)
		})
		assertReverseHandoffPostgresFenced(t, pgReaderDSN, pgRuntimeDSN, intent.Forward.RuntimeRole, true)
		t.Logf("reverse handoff aborted and replayed; PostgreSQL runtime committed a fixture project write with both MySQL writers fenced (receipt sha256=%x)", sha256.Sum256(aborted))
		return
	}

	authorized := readDecision(handoffFixtureAuthorize, "authorized", true)
	replay(handoffFixtureAuthorize, authorized)
	rejectDecision(handoffFixtureAuthorize, operatorDSN, handoffFixtureUnavailable, handoffFixtureUnavailable, "", "-db-migration-source-sha256="+strings.Repeat("0", 64))
	rejectDecision(handoffFixtureAuthorize, operatorDSN, handoffFixtureUnavailable, handoffFixtureUnavailable, "", "-db-reverse-candidate-writer-account=unexpected_stager@%")
	assertReverseHandoffRuntimeLocked(t, fixture)
	assertReverseHandoffPostgresFenced(t, pgReaderDSN, pgRuntimeDSN, intent.Forward.RuntimeRole, true)
	const reconcile = "returning to PostgreSQL requires reconciliation of candidate writes"
	rejectDecision(handoffFixtureAbort, operatorDSN, handoffFixtureUnavailable, handoffFixtureUnavailable, reconcile)

	fixture.exec(t, "ALTER USER 'reverse_e2e_handoff'@'%' ACCOUNT LOCK")
	fixture.exec(t, "ALTER USER 'reverse_e2e_runtime'@'%' ACCOUNT UNLOCK")
	authorizationSHA := fmt.Sprintf("%x", sha256.Sum256(authorized))
	rejectWorker(fixture.runtimeDSN, "", "", "", "marked MySQL reverse candidate requires dedicated runtime credentials")
	rejectWorker(handoffFixtureUnavailable, fixture.runtimeDSN, strings.Repeat("0", 64), authorizationSHA, "")
	rejectWorker(handoffFixtureUnavailable, fixture.runtimeDSN, staged.CandidateIdentitySHA256, strings.Repeat("0", 64),
		"MySQL reverse runtime authorization receipt differs from the configured SHA-256")
	workerCtx, stopWorker := context.WithTimeout(ctx, 40*time.Second)
	defer stopWorker()
	worker := workerCommand(workerCtx, handoffFixtureUnavailable, fixture.runtimeDSN, staged.CandidateIdentitySHA256, authorizationSHA)
	runReverseHandoffCandidateWorker(t, workerCtx, worker, fixture, projectID, func(out []byte) string {
		checkOutput(out)
		return redactor.Replace(string(out))
	}, func() {
		assertReverseHandoffPostgresFenced(t, pgReaderDSN, pgRuntimeDSN, intent.Forward.RuntimeRole, true)
		assertReverseOriginalStillFrozen(t, originalAdmin, projectID)
	})
	if postgresAbandonment != nil {
		assertReverseRuntimeIssueDispatch(t, fixture.runtimeDSN, *postgresAbandonment)
	}

	fixture.exec(t, "ALTER USER 'reverse_e2e_runtime'@'%' ACCOUNT LOCK")
	fixture.exec(t, "ALTER USER 'reverse_e2e_handoff'@'%' ACCOUNT UNLOCK")
	rejectDecision(handoffFixtureAbort, operatorDSN, handoffFixtureUnavailable, handoffFixtureUnavailable, reconcile)
	replay(handoffFixtureAuthorize, authorized)
	fixture.exec(t, "ALTER USER 'reverse_e2e_handoff'@'%' ACCOUNT LOCK")
	assertReverseHandoffPostgresFenced(t, pgReaderDSN, pgRuntimeDSN, intent.Forward.RuntimeRole, true)
	assertReverseOriginalStillFrozen(t, originalAdmin, projectID)
	t.Logf("real mantis-execution Worker persisted a candidate heartbeat and the candidate runtime committed a project write; authorization replayed and abort remained terminal (receipt sha256=%s)", authorizationSHA)
}

func reverseHandoffFixtureRedactor(credentials []string) *strings.Replacer {
	var replacements []string
	for _, dsn := range credentials {
		replacements = append(replacements, dsn, "[redacted]")
		if target, err := url.Parse(dsn); err == nil && target.User != nil {
			if password, _ := target.User.Password(); password != "" {
				replacements = append(replacements, target.User.String(), "[redacted]", password, "[redacted]")
			}
		} else if cfg, err := mysql.ParseDSN(dsn); err == nil && cfg.Passwd != "" {
			replacements = append(replacements, cfg.Passwd, "[redacted]")
		}
	}
	return strings.NewReplacer(replacements...)
}

func prepareReverseHandoffCandidateFixture(t *testing.T, fixture reverseCandidateFixture) string {
	t.Helper()
	fixture.exec(t, `CREATE TABLE execution_reverse_handoff (
		slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1),
		receipt JSON NOT NULL
	) ENGINE=InnoDB`)

	cfg, err := mysql.ParseDSN(fixture.runtimeDSN)
	if err != nil {
		t.Fatal("parse previously guarded candidate runtime credential")
	}
	cfg.User, cfg.Passwd = "reverse_e2e_handoff", rand.Text()
	fixture.exec(t, "CREATE USER 'reverse_e2e_handoff'@'%' IDENTIFIED BY '"+cfg.Passwd+"' ACCOUNT LOCK")
	db := quoteReverseCandidateFixtureName(fixture.binding.Database)
	for _, query := range []string{
		"GRANT SELECT ON " + db + ".* TO 'reverse_e2e_handoff'@'%'",
		"GRANT SELECT ON performance_schema.threads TO 'reverse_e2e_handoff'@'%'",
		"GRANT SELECT ON performance_schema.replication_connection_configuration TO 'reverse_e2e_handoff'@'%'",
		"GRANT SELECT (User, Host, account_locked, Super_priv, Create_user_priv, Grant_priv) ON mysql.user TO 'reverse_e2e_handoff'@'%'",
		"GRANT INSERT ON " + db + "." + handoffFixtureJournal + " TO 'reverse_e2e_handoff'@'%'",
		"GRANT SELECT ON " + db + ".* TO 'reverse_e2e_runtime'@'%'",
	} {
		fixture.exec(t, query)
	}

	rows, err := fixture.admin.QueryContext(t.Context(), `SELECT TABLE_NAME FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'
		AND TABLE_NAME NOT IN ('mantis_execution_schema_history', ?, ?) ORDER BY TABLE_NAME`, reverseCandidateFixtureJournal, handoffFixtureJournal)
	if err != nil {
		t.Fatal("list candidate release tables for exact runtime grants")
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			t.Fatal("read candidate release table")
		}
		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		t.Fatal("read candidate release tables")
	}
	if err := rows.Close(); err != nil {
		t.Fatal("close candidate release table cursor")
	}
	for _, table := range tables {
		fixture.exec(t, "GRANT INSERT, UPDATE, DELETE ON "+db+"."+quoteReverseCandidateFixtureName(table)+" TO 'reverse_e2e_runtime'@'%'")
	}
	return cfg.FormatDSN()
}

func assertReverseHandoffRuntimeLocked(t *testing.T, fixture reverseCandidateFixture) {
	t.Helper()
	runtime, err := executionstorage.ConnectMySQL(t.Context(), fixture.runtimeDSN, false)
	if err == nil {
		runtime.Close()
		t.Fatal("candidate MySQL runtime account connected through the handoff fence")
	}
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 3118 {
		t.Fatal("candidate MySQL runtime did not report an account lock")
	}
}

func guardReverseHandoffPostgres(t *testing.T, readerDSN, runtimeDSN, role string) string {
	t.Helper()
	reader, readerErr := url.Parse(readerDSN)
	runtime, runtimeErr := url.Parse(runtimeDSN)
	if readerErr != nil || runtimeErr != nil || reader.User == nil || runtime.User == nil ||
		runtime.Scheme != reader.Scheme || runtime.Hostname() != "127.0.0.1" || runtime.Host != reader.Host ||
		runtime.Path != reader.Path || runtime.RawQuery != reader.RawQuery || runtime.User.Username() != role || reader.User.Username() == role {
		t.Fatal("requires a separate runtime account on the exact loopback PostgreSQL fixture with identical verify-full TLS settings")
	}
	db := guardedPostgresReleaseConnection(t, readerDSN)
	defer db.Close()
	var name string
	var version int
	var tls bool
	if err := db.QueryRowContext(t.Context(), `SELECT current_database(), current_setting('server_version_num')::integer,
		(SELECT ssl FROM pg_catalog.pg_stat_ssl WHERE pid = pg_backend_pid())`).Scan(&name, &version, &tls); err != nil || version != 160015 || !tls {
		t.Fatalf("requires PostgreSQL 16.15 with a verified TLS session (found %d, TLS %t): %v", version, tls, err)
	}
	return name
}

func assertReverseHandoffPostgresFenced(t *testing.T, readerDSN, runtimeDSN, role string, schemaFenced bool) {
	t.Helper()
	reader := guardedPostgresReleaseConnection(t, readerDSN)
	defer reader.Close()
	var login, connect, schemaUsage bool
	if err := reader.QueryRowContext(t.Context(), `SELECT rolcanlogin, has_database_privilege(oid, current_database(), 'CONNECT'),
		has_schema_privilege(oid, 'mantis_execution', 'USAGE') FROM pg_catalog.pg_roles WHERE rolname = $1`, role).
		Scan(&login, &connect, &schemaUsage); err != nil || login || connect || schemaUsage == schemaFenced {
		t.Fatalf("unexpected PostgreSQL runtime fence (LOGIN=%t, CONNECT=%t, USAGE=%t): %v", login, connect, schemaUsage, err)
	}
	conn, err := pgx.Connect(t.Context(), runtimeDSN)
	if err == nil {
		_ = conn.Close(t.Context())
		t.Fatal("original PostgreSQL runtime unexpectedly connected")
	}
	var refused *pgconn.PgError
	if !errors.As(err, &refused) || refused.Code != "28000" {
		t.Fatal("PostgreSQL runtime was refused for a reason other than its NOLOGIN fence")
	}
}

func restoreReverseHandoffPostgresFixture(t *testing.T, readerDSN, runtimeDSN string, execAdmin func(string, ...any), role, database, projectID string, assertMySQLFences func()) {
	t.Helper()
	ctx := t.Context()
	reader := guardedPostgresReleaseConnection(t, readerDSN)
	defer reader.Close()
	var before sql.NullString
	if err := reader.QueryRowContext(ctx, "SELECT name FROM mantis_execution.projects WHERE id = $1", projectID).Scan(&before); err != nil {
		t.Fatalf("read original PostgreSQL fixture project name: %v", err)
	}

	defer func() {
		// The parent reverse test independently recomputes the original source
		// manifest, so return its input to the exact pre-handoff fixture state.
		execAdmin("UPDATE mantis_execution.projects SET name = $1 WHERE id = $2", before, projectID)
		execAdmin("ALTER ROLE " + role + " NOLOGIN")
		execAdmin("REVOKE CONNECT ON DATABASE " + database + " FROM " + role)
		execAdmin("REVOKE USAGE ON SCHEMA mantis_execution FROM " + role)
	}()
	execAdmin("GRANT USAGE ON SCHEMA mantis_execution TO " + role)
	execAdmin("GRANT CONNECT ON DATABASE " + database + " TO " + role)
	execAdmin("ALTER ROLE " + role + " LOGIN")
	runtime := guardedPostgresReleaseConnection(t, runtimeDSN)
	defer runtime.Close()
	const resumed = "PostgreSQL runtime resumed after reverse abort"
	result, err := runtime.ExecContext(ctx, "UPDATE mantis_execution.projects SET name = $1 WHERE id = $2", resumed, projectID)
	if err != nil {
		t.Fatalf("restored PostgreSQL runtime could not commit its fixture write: %v", err)
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		t.Fatalf("restored PostgreSQL runtime changed %d project rows: %v", count, err)
	}
	var observed string
	if err := reader.QueryRowContext(ctx, "SELECT name FROM mantis_execution.projects WHERE id = $1", projectID).Scan(&observed); err != nil || observed != resumed {
		t.Fatalf("independent PostgreSQL reader did not observe the resumed runtime write: %v", err)
	}
	assertMySQLFences()
}

func runReverseHandoffCandidateWorker(t *testing.T, ctx context.Context, worker *exec.Cmd, fixture reverseCandidateFixture,
	projectID string, sanitizeOutput func([]byte) string, assertSourcesFenced func(),
) {
	t.Helper()
	runMySQLReverseCandidateWorker(t, ctx, worker, fixture, projectID, handoffFixtureJournal, sanitizeOutput, assertSourcesFenced)
}

func runMySQLReverseCandidateWorker(t *testing.T, ctx context.Context, worker *exec.Cmd, fixture reverseCandidateFixture,
	projectID, journal string, sanitizeOutput func([]byte) string, assertSourcesFenced func(),
) {
	t.Helper()
	var output bytes.Buffer
	worker.Stdout, worker.Stderr = &output, &output
	if err := worker.Start(); err != nil {
		t.Fatalf("start native mantis-execution Worker: %v", err)
	}
	t.Log("REVERSE_WORKER_PHASE process-started")
	done := make(chan error, 1)
	go func() { done <- worker.Wait() }()
	finished := false
	defer func() {
		if !finished {
			_ = worker.Process.Kill()
			<-done
		}
		sanitizeOutput(output.Bytes())
	}()
	timer := time.NewTicker(50 * time.Millisecond)
	defer timer.Stop()
	for {
		var ready bool
		err := fixture.admin.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM engine_instances
			WHERE instance_id = ? AND role = 'worker' AND heartbeat_at IS NOT NULL AND lease_until > UTC_TIMESTAMP())`,
			handoffFixtureInstanceID).Scan(&ready)
		if err != nil {
			t.Fatalf("inspect candidate Worker heartbeat: %v", err)
		}
		if ready {
			t.Log("REVERSE_WORKER_PHASE heartbeat-persisted")
			break
		}
		select {
		case err := <-done:
			finished = true
			t.Log("REVERSE_WORKER_PHASE exited-before-heartbeat")
			t.Fatalf("native mantis-execution Worker exited before persisting its heartbeat: %v %s", err, sanitizeOutput(output.Bytes()))
		case <-ctx.Done():
			t.Log("REVERSE_WORKER_PHASE heartbeat-context-ended")
			t.Fatal("native mantis-execution Worker did not persist its heartbeat in time")
		case <-timer.C:
		}
	}

	runtime := openReverseCandidateFixture(t, fixture.runtimeDSN)
	defer runtime.Close()
	var user, uuid, database string
	if err := runtime.QueryRowContext(ctx, "SELECT CURRENT_USER(), @@GLOBAL.server_uuid, DATABASE()").Scan(&user, &uuid, &database); err != nil ||
		user != handoffFixtureRuntime || uuid != fixture.binding.ServerUUID || database != fixture.binding.Database {
		t.Fatal("candidate business write login does not match the authorized runtime and server identity")
	}
	t.Log("REVERSE_WORKER_PHASE runtime-account-verified")
	const written = "MySQL candidate runtime write after authorized handoff"
	result, err := runtime.ExecContext(ctx, "UPDATE projects SET name = ? WHERE id = ?", written, projectID)
	if err != nil {
		t.Fatalf("authorized candidate runtime could not commit its fixture project write: %v", err)
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		t.Fatalf("authorized candidate runtime changed %d project rows: %v", count, err)
	}
	var observed string
	if err := fixture.admin.QueryRowContext(ctx, "SELECT name FROM projects WHERE id = ?", projectID).Scan(&observed); err != nil || observed != written {
		t.Fatalf("independent MySQL connection did not observe the authorized runtime write: %v", err)
	}
	t.Log("REVERSE_WORKER_PHASE committed-write-read-back")
	if _, err := runtime.ExecContext(ctx, "UPDATE "+quoteReverseCandidateFixtureName(journal)+" SET receipt = receipt WHERE slot = 1"); err == nil {
		t.Fatal("candidate runtime could edit the immutable handoff journal")
	} else {
		var refused *mysql.MySQLError
		if !errors.As(err, &refused) || (refused.Number != 1142 && refused.Number != 1143) {
			t.Fatal("candidate handoff journal update did not fail on privileges")
		}
	}
	assertSourcesFenced()
	t.Log("REVERSE_WORKER_PHASE journal-and-source-fences-verified")
	if err := worker.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("stop native candidate Worker: %v", err)
	}
	err = <-done
	finished = true
	if err != nil {
		t.Fatalf("native candidate Worker did not shut down cleanly: %v %s", err, sanitizeOutput(output.Bytes()))
	}
	t.Log("REVERSE_WORKER_PHASE process-stopped")
}
