// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSQLiteActionInboxUpgradeIndexesExistingRowsAndAuditsReadiness(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "previous-release.sqlite")
	db, err := open(path, "rwc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	steps, err := plan()
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range steps[:2] {
		if _, err := db.ExecContext(ctx, step.sql); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO mantis_execution_schema_history
			(version, filename, sha256, batch_id, applied_at) VALUES (?, ?, ?, ?, ?)`,
			step.Version, step.Filename, step.SHA256, "previous-batch", time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(ctx, `PRAGMA user_version = 2;
		INSERT INTO runs (id, status, execution_context) VALUES ('old-stamped', 'failed', '{"projectId":"desktop"}'),
			('old-legacy', 'waiting', '{"issueId":"old-issue"}'), ('old-corrupt', 'failed', '{bad');
		INSERT INTO issues (id, payload) VALUES ('old-issue', '{"projectId":"desktop"}');`); err != nil {
		t.Fatal(err)
	}
	audit, err := MigrateSQLite(ctx, path)
	if err != nil || audit.Version != 4 || len(audit.Pending) != 0 {
		t.Fatalf("v2 upgrade failed: %+v %v", audit, err)
	}
	for table, predicate := range map[string]string{
		"execution_inbox_direct":      "project_id = 'desktop' AND run_id = 'old-stamped'",
		"execution_inbox_legacy":      "issue_id = 'old-issue' AND run_id = 'old-legacy'",
		"execution_inbox_issue_scope": "project_id = 'desktop' AND issue_id = 'old-issue'",
	} {
		var count int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+table+" WHERE "+predicate).Scan(&count); err != nil || count != 1 {
			t.Fatalf("historical row omitted from %s: count=%d err=%v", table, count, err)
		}
	}
	var marker string
	if err := db.QueryRowContext(ctx, "SELECT failure_id FROM execution_run_failure_episodes WHERE run_id = 'old-stamped'").Scan(&marker); err != nil || len(marker) != 32 {
		t.Fatalf("v2 failed Run had no migrated failure episode: %q %v", marker, err)
	}
	if _, err := db.ExecContext(ctx, "DROP INDEX idx_execution_inbox_legacy"); err != nil {
		t.Fatal(err)
	}
	if _, err := AuditSQLite(ctx, path); err == nil || !strings.Contains(err.Error(), "idx_execution_inbox_legacy") {
		t.Fatalf("audit did not reject missing inbox readiness index: %v", err)
	}
	if reopened, err := OpenSQLite(ctx, path); err == nil {
		reopened.Close()
		t.Fatal("opened SQLite after inbox schema drift")
	}
}

func TestSQLiteFailureAcknowledgementAuditRejectsMissingEpisodeTrigger(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "acknowledgements.sqlite")
	if _, err := MigrateSQLite(ctx, path); err != nil {
		t.Fatal(err)
	}
	db, err := open(path, "rw")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const name = "execution_run_failure_episode_node_update"
	if _, err := db.ExecContext(ctx, "DROP TRIGGER "+name); err != nil {
		t.Fatal(err)
	}
	if _, err := AuditSQLite(ctx, path); err == nil || !strings.Contains(err.Error(), name) {
		t.Fatalf("audit accepted missing failure episode trigger: %v", err)
	}
}
