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

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"github.com/go-sql-driver/mysql"
)

func TestMySQLExecutionReleaseLifecycle(t *testing.T) {
	const releaseVersion = 3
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
	if err != nil || empty.Version != 0 || empty.TargetVersion != releaseVersion || len(empty.Pending) != releaseVersion {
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
	if first.audit.Version != releaseVersion || len(first.audit.History) != releaseVersion ||
		!reflect.DeepEqual(first.audit, second.audit) || len(first.audit.Attempts) != releaseVersion {
		t.Fatalf("installers disagreed or duplicated migration batches: %+v, %+v", first, second)
	}
	for _, step := range first.audit.History {
		if step.BatchID == "" || step.BatchID != first.audit.History[0].BatchID || step.Applied == "" {
			t.Fatalf("missing MySQL release batch evidence: %+v", step)
		}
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
	execute("UPDATE mantis_execution_schema_history SET version = 99 WHERE version = ?", releaseVersion)
	rejectStartup("schema audit mismatch at SQL version 99")
	execute("UPDATE mantis_execution_schema_history SET version = ? WHERE version = 99", releaseVersion)
	execute("ALTER TABLE run_artifacts MODIFY COLUMN content TEXT")
	rejectStartup("did not produce its expected catalog")
	execute("ALTER TABLE run_artifacts MODIFY COLUMN content MEDIUMTEXT")
	execute("RENAME TABLE issue_dispatch_attempts TO hidden_issue_dispatch_attempts")
	rejectStartup("SQL version 3 (057_mantis_issue_dispatch_attempts.sql) did not produce its expected catalog")
	execute("RENAME TABLE hidden_issue_dispatch_attempts TO issue_dispatch_attempts")
	execute("ALTER TABLE issue_dispatch_attempts DROP INDEX idx_issue_dispatch_attempts_issue_sequence")
	rejectStartup("issue dispatch attempt ledger differs from the release definition")
	execute("ALTER TABLE issue_dispatch_attempts ADD INDEX idx_issue_dispatch_attempts_issue_sequence (issue_id, issue_sequence)")
	execute("ALTER TABLE runs DROP INDEX idx_runs_workflow_updated")
	rejectStartup("missing index idx_runs_workflow_updated")
	if _, err := admin("status"); err == nil || !strings.Contains(err.Error(), "missing index idx_runs_workflow_updated") {
		t.Fatalf("status failed to report dropped index: %v", err)
	}
	execute("ALTER TABLE runs ADD INDEX idx_runs_workflow_updated (workflow_id, updated_at)")
	if status, err := admin("status"); err != nil || !reflect.DeepEqual(status, first.audit) {
		t.Fatalf("restored schema did not match the original history: %+v (%v)", status, err)
	}

	// Reconstruct v2 so the upgrade actually executes SQL 057 instead of
	// recognizing the table created by the fresh-install baseline.
	store, err = db.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	project := domain.Project{ID: "mysql-release-existing-project", Name: "Preserved project"}
	if err := store.PutProject(project); err != nil {
		store.Close()
		t.Fatal(err)
	}
	store.Close()
	execute("DROP TABLE issue_dispatch_attempts")
	execute("DELETE FROM mantis_execution_schema_history WHERE version = ?", releaseVersion)
	prior, err := admin("status")
	if err != nil || prior.Version != 2 || len(prior.Pending) != 1 ||
		prior.Pending[0].Filename != "057_mantis_issue_dispatch_attempts.sql" || !reflect.DeepEqual(prior.History, first.audit.History[:2]) {
		t.Fatalf("the v2 fixture has an unexpected audit history: %+v (%v)", prior, err)
	}
	rejectStartup("schema version 2, need 3")
	upgraded, err := admin("upgrade")
	if err != nil || upgraded.Version != releaseVersion || len(upgraded.Pending) != 0 || len(upgraded.History) != releaseVersion ||
		!reflect.DeepEqual(upgraded.History[:2], prior.History) || upgraded.History[2].BatchID == prior.History[1].BatchID {
		t.Fatalf("v2 to v3 upgrade changed earlier history or lost the new migration: %+v (%v)", upgraded, err)
	}
	store, err = db.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if existing, found := store.Project(project.ID); !found || existing.Name != project.Name {
		t.Fatal("SQL 057 did not preserve the existing project")
	}
}
