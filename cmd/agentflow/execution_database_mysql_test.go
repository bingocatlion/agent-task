// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"encoding/json"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"github.com/go-sql-driver/mysql"
)

func TestMySQLExecutionReleaseLifecycle(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_AUDIT_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_AUDIT_DSN to a new MySQL fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid execution MySQL audit fixture DSN")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || host != "127.0.0.1" || config.Net != "tcp" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("execution MySQL audit fixture requires an empty mantis_test_* database on 127.0.0.1")
	}
	ctx := t.Context()
	connection, err := executionstorage.ConnectMySQL(ctx, dsn, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { connection.Close() })
	var tableCount int
	if err := connection.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()").Scan(&tableCount); err != nil || tableCount > 0 {
		t.Fatalf("the audit fixture must be empty: tables=%d (%v)", tableCount, err)
	}
	db := executionDatabase{driver: "mysql", mysql: dsn}
	admin := func(action string) (executionstorage.Audit, error) {
		var body bytes.Buffer
		err := db.administer(ctx, action, &body)
		var result executionstorage.Audit
		if decodeErr := json.Unmarshal(body.Bytes(), &result); decodeErr != nil {
			t.Errorf("decode MySQL %s result: %v", action, decodeErr)
		}
		return result, err
	}
	rejectStartup := func(message string) {
		t.Helper()
		store, err := db.open(ctx)
		if store != nil {
			store.Close()
		}
		if err == nil || !strings.Contains(err.Error(), message) {
			t.Fatalf("unexpected MySQL readiness result: %v", err)
		}
	}
	execute := func(query string, args ...any) {
		t.Helper()
		if _, err := connection.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	empty, err := admin("status")
	if err != nil || empty.Version != 0 || len(empty.Pending) != 2 {
		t.Fatalf("expected pending releases on the empty database: %+v (%v)", empty, err)
	}
	rejectStartup("schema version 0")
	if _, err := admin("upgrade"); err == nil {
		t.Fatal("upgrade initialized an empty execution database")
	}
	if err := connection.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()").Scan(&tableCount); err != nil || tableCount != 0 {
		t.Fatalf("status or rejected startup modified the catalog: tables=%d (%v)", tableCount, err)
	}

	type report struct {
		audit executionstorage.Audit
		err   error
	}
	start := make(chan struct{})
	reports := make(chan report, 2)
	for range 2 {
		go func() {
			<-start
			result, err := admin("init")
			reports <- report{result, err}
		}()
	}
	close(start)
	first, second := <-reports, <-reports
	if first.err != nil || second.err != nil {
		t.Fatalf("concurrent database installs failed: %v and %v", first.err, second.err)
	}
	if first.audit.Version != 2 || len(first.audit.History) != 2 ||
		!reflect.DeepEqual(first.audit, second.audit) || len(first.audit.Attempts) != 2 ||
		first.audit.History[0].BatchID == "" || first.audit.History[0].BatchID != first.audit.History[1].BatchID {
		t.Fatalf("installers disagreed or duplicated migration batches: %+v, %+v", first, second)
	}
	store, err := db.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	store.Close()
	if status, err := admin("upgrade"); err != nil || !reflect.DeepEqual(status, first.audit) {
		t.Fatalf("repeat upgrade changed history: %+v (%v)", status, err)
	}

	execute("UPDATE mantis_execution_schema_history SET sha256 = REPEAT('0', 64) WHERE version = 1")
	rejectStartup("schema audit mismatch at SQL version 1")
	if _, err := admin("upgrade"); err == nil {
		t.Fatal("upgrade accepted a mutated checksum")
	}
	execute("UPDATE mantis_execution_schema_history SET sha256 = ? WHERE version = 1", first.audit.History[0].SHA256)
	execute("UPDATE mantis_execution_schema_history SET version = 99 WHERE version = 2")
	rejectStartup("schema audit mismatch at SQL version 99")
	execute("UPDATE mantis_execution_schema_history SET version = 2 WHERE version = 99")
	execute("ALTER TABLE run_artifacts MODIFY COLUMN content TEXT")
	rejectStartup("did not produce its expected catalog")
	execute("ALTER TABLE run_artifacts MODIFY COLUMN content MEDIUMTEXT")
	execute("ALTER TABLE runs DROP INDEX idx_runs_workflow_updated")
	rejectStartup("missing index idx_runs_workflow_updated")
	if _, err := admin("status"); err == nil || !strings.Contains(err.Error(), "missing index idx_runs_workflow_updated") {
		t.Fatalf("status failed to report dropped index: %v", err)
	}
	execute("ALTER TABLE runs ADD INDEX idx_runs_workflow_updated (workflow_id, updated_at)")
	if status, err := admin("status"); err != nil || !reflect.DeepEqual(status, first.audit) {
		t.Fatalf("restored schema did not match the original history: %+v (%v)", status, err)
	}
}
