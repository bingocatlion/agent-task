// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestMySQLReverseCandidateGrants(t *testing.T) {
	for _, tc := range []struct {
		grant           string
		writer, allowed bool
	}{
		{"GRANT USAGE ON *.* TO `fixture`@`%`", false, true},
		{"GRANT SELECT ON `candidate`.* TO `fixture`@`%`", false, true},
		{"GRANT SELECT (User, Host, account_locked) ON `mysql`.`user` TO `fixture`@`%`", false, true},
		{"GRANT SELECT, INSERT ON `candidate`.`runs` TO `fixture`@`%`", true, true},
		{"GRANT SELECT, INSERT ON `candidate`.`issue_dispatch_attempts` TO `fixture`@`%`", true, true},
		{"GRANT INSERT ON `candidate`.`issue_dispatch_attempts` TO `fixture`@`%`", false, false},
		{"GRANT UPDATE ON `candidate`.`issue_dispatch_attempts` TO `fixture`@`%`", true, false},
		{"GRANT INSERT ON `other`.`issue_dispatch_attempts` TO `fixture`@`%`", true, false},
		{"GRANT INSERT ON `candidate`.`execution_reverse_migration_batches` TO `fixture`@`%`", true, true},
		{"GRANT INSERT ON `candidate`.`runs` TO `fixture`@`%`", false, false},
		{"GRANT INSERT ON `candidate`.* TO `fixture`@`%`", true, false},
		{"GRANT INSERT ON `original`.`runs` TO `fixture`@`%`", true, false},
		{"GRANT SELECT, INSERT, UPDATE ON `candidate`.`runs` TO `fixture`@`%`", true, false},
		{"GRANT SELECT (slot), UPDATE (receipt) ON `candidate`.`execution_reverse_migration_batches` TO `fixture`@`%`", true, false},
		{"GRANT SELECT ON `candidate`.`runs` TO `fixture`@`%` WITH GRANT OPTION", true, false},
		{"GRANT `runtime`@`%` TO `fixture`@`%`", true, false},
	} {
		if actual := mysqlReverseCandidateGrant(tc.grant, "candidate", tc.writer); actual != tc.allowed {
			t.Errorf("allow %q (writer %v) = %v, want %v", tc.grant, tc.writer, actual, tc.allowed)
		}
	}
}

func TestMySQLReverseCandidateIssueDispatchFormat(t *testing.T) {
	legacy, err := mysqlReverseRelationsForDigest(postgresReverseMigrationFormat)
	if err != nil || len(legacy) != len(mysqlReverseRelations()) {
		t.Fatalf("unexpected v1 relation count: %d, %v", len(legacy), err)
	}
	ledger, err := mysqlReverseRelationsForDigest(postgresReverseIssueDispatchMigrationFormat)
	if err != nil || len(ledger) != len(legacy)+1 {
		t.Fatalf("unexpected v2 relation count: %d, %v", len(ledger), err)
	}
	last := ledger[len(ledger)-1]
	if last.name != "issue_dispatch_attempts" || !slices.Equal(last.key, []string{"task_id", "generation"}) ||
		len(last.columns) != 12 || !strings.Contains(last.selectRows, "ORDER BY CAST(`task_id` AS BINARY), `generation`") {
		t.Fatalf("unexpected exact Issue ledger projection: %+v", last)
	}
	if _, err := mysqlReverseRelationsForDigest("unknown"); err == nil {
		t.Fatal("unrecognized reverse projection was accepted")
	}
	grant := "GRANT INSERT ON `candidate`.`issue_dispatch_attempts` TO `fixture`@`%`"
	if mysqlReverseCandidateJournalGrant(grant, "candidate", mongoMySQLReverseCandidateJournal, true) {
		t.Fatal("PostgreSQL-specific Issue dispatch grant leaked into the MongoDB lane")
	}
}

func TestMySQLReverseCandidateOriginalDispatch(t *testing.T) {
	instant := time.Date(2026, 12, 15, 1, 2, 3, 456000000, time.UTC)
	original := map[string]mysqlMigrationDispatchReceipt{
		"retired": {entry: MySQLDispatchAuditKey{Key: "retired", RunID: "deleted-run", Fingerprint: strings.Repeat("f", 64)}, createdAt: instant},
	}
	for _, tc := range []struct {
		key, run, fingerprint string
		when                  time.Time
		want                  bool
	}{
		{"retired", "deleted-run", strings.Repeat("f", 64), instant, true},
		{"retired", "changed-run", strings.Repeat("f", 64), instant, false},
		{"retired", "deleted-run", strings.Repeat("a", 64), instant, false},
		{"retired", "deleted-run", strings.Repeat("f", 64), instant.Add(time.Microsecond), false},
		{"new-key", "new-run", strings.Repeat("a", 64), instant, true},
	} {
		row := PostgresMySQLReverseStageRow{Table: "run_dispatch_keys", Values: []any{"fixture", tc.key, tc.fingerprint, tc.run, tc.when}}
		if err := reconcileMySQLReverseDispatchRow(row, original); (err == nil) != tc.want {
			t.Fatalf("unexpected dispatch reconciliation result for %s: %v", tc.key, err)
		}
	}
}

func TestMySQLReverseCandidateJournalLive(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_REVERSE_MYSQL_CANDIDATE_DSN")
	if dsn == "" {
		t.Skip("requires a fresh dedicated loopback MySQL 8.4 candidate instance with events disabled")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid disposable MySQL candidate fixture DSN")
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || host != "127.0.0.1" || cfg.Net != "tcp" || !strings.HasPrefix(cfg.DBName, "mantis_test_reverse_candidate_") {
		t.Fatal("MySQL candidate fixture requires a loopback mantis_test_reverse_candidate_* database")
	}
	ctx := t.Context()
	admin, err := ConnectMySQL(ctx, dsn, true)
	if err != nil {
		t.Fatal("open disposable MySQL candidate installer")
	}
	defer admin.Close()
	admin.SetMaxIdleConns(0)
	var uuid string
	var clean bool
	err = admin.QueryRowContext(ctx, `SELECT @@GLOBAL.server_uuid, DATABASE() = ? AND VERSION() LIKE '8.4.%'
		AND NOT @@GLOBAL.read_only AND NOT @@GLOBAL.super_read_only AND @@GLOBAL.event_scheduler IN ('OFF','DISABLED')
		AND NOT EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE())
		AND NOT EXISTS (SELECT 1 FROM information_schema.SCHEMATA
			WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys', DATABASE()))
		AND NOT EXISTS (SELECT 1 FROM mysql.user WHERE User LIKE 'reverse_fixture_%')`, cfg.DBName).Scan(&uuid, &clean)
	if err != nil || !clean {
		t.Fatalf("requires a clean dedicated MySQL 8.4 fixture instance with events disabled: %v", err)
	}
	relations := mysqlReverseRelations()
	if _, err := ApplyMySQL(ctx, admin, true, func(ctx context.Context, conn *sql.Conn) error {
		return prepareMySQLReverseCandidateFixture(ctx, conn, relations)
	}); err != nil {
		t.Fatal(err)
	}

	writerName, readerName, runtimeName := "reverse_fixture_writer", "reverse_fixture_reader", "reverse_fixture_runtime"
	writerPassword, readerPassword, runtimePassword := rand.Text(), rand.Text(), rand.Text()
	adminExec := func(query string) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query); err != nil {
			t.Fatal("configure disposable MySQL candidate fixture")
		}
	}
	account := func(name string) string { return "'" + name + "'@'%'" }
	adminExec("CREATE USER " + account(writerName) + " IDENTIFIED BY '" + writerPassword + "'")
	adminExec("CREATE USER " + account(readerName) + " IDENTIFIED BY '" + readerPassword + "' ACCOUNT LOCK")
	adminExec("CREATE USER " + account(runtimeName) + " IDENTIFIED BY '" + runtimePassword + "' ACCOUNT LOCK")
	database := quoteMySQLReverseName(cfg.DBName)
	for _, name := range []string{writerName, readerName} {
		grantee := " TO " + account(name)
		adminExec("GRANT SELECT ON " + database + ".*" + grantee)
		adminExec("GRANT SELECT ON performance_schema.threads" + grantee)
		adminExec("GRANT SELECT ON performance_schema.replication_connection_configuration" + grantee)
		adminExec("GRANT SELECT (User, Host, account_locked, Super_priv, Create_user_priv, Grant_priv) ON mysql.user" + grantee)
	}
	for _, relation := range relations {
		adminExec("GRANT INSERT ON " + database + "." + quoteMySQLReverseName(relation.name) + " TO " + account(writerName))
	}
	adminExec("GRANT INSERT ON " + database + "." + quoteMySQLReverseName(mysqlReverseJournal) + " TO " + account(writerName))
	open := func(name, password string) (*sql.DB, error) {
		config := cfg.Clone()
		config.User, config.Passwd = name, password
		conn, err := ConnectMySQL(ctx, config.FormatDSN(), false)
		if err == nil {
			// The fixture drain and the operation use the same role session.
			conn.SetMaxOpenConns(1)
			conn.SetMaxIdleConns(1)
		}
		return conn, err
	}
	writer, err := open(writerName, writerPassword)
	if err != nil {
		t.Fatal("open MySQL candidate writer")
	}
	defer writer.Close()
	if runtime, err := open(runtimeName, runtimePassword); err == nil {
		runtime.Close()
		t.Fatal("ordinary runtime authenticated against MySQL candidate")
	}

	intent := MySQLReverseCandidateIntent{
		Candidate: MySQLReverseCandidate{ServerUUID: uuid, Database: cfg.DBName, WriterAccount: writerName + "@%", ReaderAccount: readerName + "@%"},
		Forward: MySQLPostgresCutover{MySQLPostgresMigrationBatch: MySQLPostgresMigrationBatch{
			ProjectID: "candidate-fixture", BatchID: "fixture-1", SourceSHA256: strings.Repeat("a", 64),
		}, RuntimeRole: "fixture_runtime"},
		ReverseSHA256: strings.Repeat("b", 64),
	}
	expectStageError := func(intent MySQLReverseCandidateIntent, reason string) {
		t.Helper()
		if _, err := StagePostgresMySQLReverseCandidate(ctx, writer, nil, intent, nil, nil); err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("stage did not reject %q: %v", reason, err)
		}
	}
	var gtidDaemon bool
	if err := writer.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM performance_schema.threads
		WHERE TYPE = 'FOREGROUND' AND PROCESSLIST_ID IS NOT NULL AND (`+mysqlReverseCandidateGTIDDaemon+`))`).Scan(&gtidDaemon); err != nil || !gtidDaemon {
		t.Fatalf("candidate fixture needs the native MySQL GTID foreground daemon: present=%v query error=%v", gtidDaemon, err)
	}
	t.Log("native MySQL GTID foreground daemon observed before guarded candidate operations")
	waitForMySQLReverseCandidateFixtureDrain(t, writer, "writer")
	heldAdmin, err := admin.Conn(ctx)
	if err != nil {
		t.Fatal("open held MySQL candidate administrator session")
	}
	defer heldAdmin.Close()
	if err := heldAdmin.PingContext(ctx); err != nil {
		t.Fatal("establish held MySQL candidate administrator session")
	}
	expectStageError(intent, "other foreground sessions")
	if err := heldAdmin.Close(); err != nil {
		t.Fatal("close held MySQL candidate administrator session")
	}
	waitForMySQLReverseCandidateFixtureDrain(t, writer, "writer")
	expectStageError(intent, "requires the fenced original")
	wrong := intent
	wrong.Candidate.ServerUUID = "99999999-aaaa-bbbb-cccc-000000000000"
	expectStageError(wrong, "explicit identity")
	adminExec("ALTER USER " + account(runtimeName) + " ACCOUNT UNLOCK")
	waitForMySQLReverseCandidateFixtureDrain(t, writer, "writer")
	expectStageError(intent, "ordinary accounts unlocked")
	adminExec("ALTER USER " + account(runtimeName) + " ACCOUNT LOCK")
	waitForMySQLReverseCandidateFixtureDrain(t, writer, "writer")

	// Exercise native candidate writes, receipt sealing, and independent
	// replay without simulating an activated PostgreSQL database in this test.
	receipt := MySQLReverseCandidateReceipt{
		Kind: "postgres-mysql-reverse-stage", Version: mysqlReverseCandidateVersion,
		ProjectID: intent.Forward.ProjectID, BatchID: intent.Forward.BatchID, PostgresRuntimeRole: intent.Forward.RuntimeRole,
		OriginalSourceSHA256: intent.Forward.SourceSHA256, ForwardStagedTargetSHA256: strings.Repeat("c", 64),
		OriginalMySQLIdentitySHA256: strings.Repeat("d", 64), OriginalMySQLServerSHA256: strings.Repeat("e", 64),
		ForwardDispatchSHA256: strings.Repeat("f", 64), CandidateIdentitySHA256: mysqlReverseCandidateIdentity(intent.Candidate),
		DigestFormat: postgresReverseMigrationFormat, ReverseSHA256: intent.ReverseSHA256,
	}
	plan := PostgresMySQLReversePlan{ProjectID: receipt.ProjectID, BatchID: receipt.BatchID, DigestFormat: receipt.DigestFormat,
		OriginalSourceSHA256: receipt.OriginalSourceSHA256, ForwardStagedTargetSHA256: receipt.ForwardStagedTargetSHA256}
	for _, commit := range []bool{false, true} {
		tx, err := writer.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		row := mysqlReverseFixtureRow(t, relations, "projects", map[string]any{"id": intent.Forward.ProjectID, "payload": json.RawMessage(`{"preserve":"source"}`)})
		if err := insertMySQLReverseRow(ctx, tx, relations, row); err != nil {
			t.Fatal(err)
		}
		digest, counts, err := digestMySQLReverseRows(ctx, tx, relations, plan)
		if err != nil {
			t.Fatal(err)
		}
		receipt.Counts = counts
		if commit {
			receipt.ReverseSHA256, intent.ReverseSHA256 = digest, digest
		}
		err = sealMySQLReverseCandidateSnapshot(ctx, tx, relations, &receipt)
		if !commit {
			if err == nil || !strings.Contains(err.Error(), "exact PostgreSQL manifest") {
				t.Fatalf("late candidate digest drift was accepted: %v", err)
			}
			_ = tx.Rollback()
			expectStageError(intent, "requires the fenced original")
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	replayed, err := StagePostgresMySQLReverseCandidate(ctx, writer, nil, intent, nil, nil)
	if err != nil || replayed.ReverseSHA256 != receipt.ReverseSHA256 || !replayed.CompletedAt.Equal(receipt.CompletedAt) {
		t.Fatalf("candidate could not replay the committed receipt: %v", err)
	}
	wrong = intent
	wrong.Forward.BatchID = "fixture-conflict"
	expectStageError(wrong, "different staging batch")

	if err := writer.Close(); err != nil {
		t.Fatal("close MySQL candidate writer before independent verification")
	}
	adminExec("ALTER USER " + account(writerName) + " ACCOUNT LOCK")
	adminExec("ALTER USER " + account(readerName) + " ACCOUNT UNLOCK")
	reader, err := open(readerName, readerPassword)
	if err != nil {
		t.Fatal("open MySQL candidate verifier")
	}
	defer reader.Close()
	if _, err := reader.ExecContext(ctx, `UPDATE execution_reverse_migration_batches SET receipt = receipt`); err == nil {
		t.Fatal("candidate verifier could change the staging journal")
	}
	waitForMySQLReverseCandidateFixtureDrain(t, reader, "verifier")
	verified, err := VerifyMySQLReverseCandidate(ctx, reader, intent)
	if err != nil || verified.ReverseSHA256 != replayed.ReverseSHA256 || !verified.CompletedAt.Equal(replayed.CompletedAt) {
		t.Fatalf("independent reader could not verify the exact receipt: %v", err)
	}
	adminExec(`UPDATE projects SET payload = JSON_SET(payload, '$.preserve', 'target')`)
	waitForMySQLReverseCandidateFixtureDrain(t, reader, "verifier")
	if _, err := VerifyMySQLReverseCandidate(ctx, reader, intent); err == nil || !strings.Contains(err.Error(), "exact PostgreSQL manifest") {
		t.Fatalf("independent reader accepted changed target content: %v", err)
	}
}

func waitForMySQLReverseCandidateFixtureDrain(t *testing.T, db *sql.DB, role string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()
	remaining := -1
	for {
		err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM performance_schema.threads
			WHERE `+mysqlReverseCandidateBlockingForeground).Scan(&remaining)
		if err == nil && remaining == 0 {
			return
		}
		if ctx.Err() != nil {
			failMySQLReverseCandidateFixtureDrain(t, db, role, remaining)
		}
		if err != nil {
			t.Fatalf("MySQL candidate fixture %s could not read foreground session count (%T)", role, err)
		}
		select {
		case <-ctx.Done():
			failMySQLReverseCandidateFixtureDrain(t, db, role, remaining)
		case <-poll.C:
		}
	}
}

func failMySQLReverseCandidateFixtureDrain(t *testing.T, db *sql.DB, role string, lastCount int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, `SELECT NAME, TYPE,
		COALESCE(PROCESSLIST_USER, ''), COALESCE(PROCESSLIST_COMMAND, '')
		FROM performance_schema.threads
		WHERE `+mysqlReverseCandidateBlockingForeground+`
		ORDER BY THREAD_ID LIMIT 8`)
	if err != nil {
		t.Logf("candidate fixture foreground metadata unavailable (%T)", err)
	} else {
		defer rows.Close()
		for rows.Next() {
			var name, kind, user, command string
			if err := rows.Scan(&name, &kind, &user, &command); err != nil {
				t.Logf("candidate fixture foreground metadata scan failed (%T)", err)
				break
			}
			t.Logf("candidate fixture foreground thread name=%q type=%q account=%q command=%q", name, kind, user, command)
		}
		if err := rows.Err(); err != nil {
			t.Logf("candidate fixture foreground metadata read failed (%T)", err)
		}
	}
	t.Fatalf("MySQL candidate fixture %s did not drain foreground sessions, last count %d", role, lastCount)
}

func prepareMySQLReverseCandidateFixture(ctx context.Context, conn *sql.Conn, relations []mysqlReverseRelation) error {
	types := map[string]string{"s": "VARCHAR(128)", "i": "BIGINT", "b": "BOOLEAN", "d": "DATETIME(6)", "j": "JSON", "x": "MEDIUMBLOB"}
	for _, relation := range relations {
		var columns, keys []string
		for i, name := range relation.columns {
			datatype := types[relation.kinds[i]]
			if relation.name == "run_artifacts" && name == "content" {
				datatype = "TEXT"
			}
			columns = append(columns, quoteMySQLReverseName(name)+" "+datatype)
		}
		for _, name := range relation.key {
			keys = append(keys, quoteMySQLReverseName(name))
		}
		columns = append(columns, "PRIMARY KEY ("+strings.Join(keys, ", ")+")")
		if _, err := conn.ExecContext(ctx, "CREATE TABLE "+quoteMySQLReverseName(relation.name)+" ("+strings.Join(columns, ", ")+
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"); err != nil {
			return err
		}
	}
	_, err := conn.ExecContext(ctx, `CREATE TABLE execution_reverse_migration_batches (
		slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1),
		receipt JSON NOT NULL
	) ENGINE=InnoDB`)
	return err
}
