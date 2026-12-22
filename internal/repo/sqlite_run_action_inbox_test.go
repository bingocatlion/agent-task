// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
)

func sqliteInboxFixture(t *testing.T) *Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

func TestSQLiteActionInboxUsesIndexedSeeks(t *testing.T) {
	store := sqliteInboxFixture(t)
	for _, test := range []struct {
		query, index string
		args         []any
	}{
		{sqliteInboxDirectSeek + " AND run_id < ? ORDER BY run_id DESC LIMIT ?", "idx_execution_inbox_direct", []any{"a", "r", 2}},
		{sqliteInboxLegacySeek + " AND run_id <= ? ORDER BY run_id DESC LIMIT ?", "idx_execution_inbox_legacy", []any{"i", "r", 2}},
		{sqliteInboxIssueSeek + " AND issue_id > ? ORDER BY issue_id LIMIT ?", "idx_execution_inbox_issue_scope", []any{"a", "i", 2}},
		{sqliteInboxApprovalSeek, "idx_execution_inbox_approval_node", []any{"r", "node", 2}},
		{"SELECT node_id, status, attempt, rework_count FROM execution_inbox_failed_nodes WHERE run_id = ? ORDER BY node_id LIMIT 1",
			"idx_execution_inbox_failed_node", []any{"r"}},
	} {
		var plan []struct{ Detail string }
		if err := store.DB.Raw("EXPLAIN QUERY PLAN "+test.query, test.args...).Scan(&plan).Error; err != nil {
			t.Fatal(err)
		}
		if len(plan) != 1 || !strings.Contains(plan[0].Detail, "SEARCH ") || !strings.Contains(plan[0].Detail, test.index) ||
			strings.Contains(plan[0].Detail, "TEMP B-TREE") || strings.Contains(plan[0].Detail, "SCAN ") {
			t.Fatalf("unbounded query for %s: %+v", test.index, plan)
		}
	}
}

func TestSQLiteActionInboxPagesAndTracksLegacyIssueScope(t *testing.T) {
	store := sqliteInboxFixture(t)
	exec := func(query string, args ...any) {
		t.Helper()
		if err := store.DB.Exec(query, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	run := func(id, project, issue, status string) {
		t.Helper()
		context, err := json.Marshal(domain.TelemetryContext{ProjectID: project, IssueID: issue})
		if err != nil {
			t.Fatal(err)
		}
		exec("INSERT INTO runs (id, status, revision, execution_generation, execution_context, snapshot, created_at, updated_at) VALUES (?, ?, 9, 4, ?, '{}', ?, ?)",
			id, status, context, "2026-01-01 00:00:00", "2026-01-01 01:00:00")
	}
	node := func(runID, nodeID, status string, attempt int, approval *domain.NodeApproval) {
		t.Helper()
		payload, err := json.Marshal(domain.NodeRun{NodeID: nodeID, Status: status, Attempt: attempt, ReworkCount: 2, Approval: approval, Output: "private"})
		if err != nil {
			t.Fatal(err)
		}
		exec("INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES (?, ?, ?, ?, ?)", runID, nodeID, status, attempt, payload)
	}
	exec(`INSERT INTO issues (id, project_id, payload) VALUES ('moved', '', '{"projectId":"project-a"}')`)
	for i := 0; i <= sqliteInboxIssueBudget; i++ {
		exec("INSERT INTO issues (id, project_id, payload) VALUES (?, 'project-a', '{}')", fmt.Sprintf("empty-%02d", i))
	}
	run("direct-failure", "project-a", "moved", "failed")
	run("legacy-failure", "\u00a0", "moved", "failed")
	run("legacy-b-null", "", "moved", "failed")
	run("legacy-a-blank", "", "moved", "failed")
	exec(`UPDATE runs SET execution_context = json_set(execution_context, '$.projectId', NULL) WHERE id = 'legacy-b-null'`)
	exec(`UPDATE runs SET execution_context = json_set(execution_context, '$.projectId', '') WHERE id = 'legacy-a-blank'`)
	node("legacy-failure", "compile", "failed", 3, nil)
	run("approval", "project-a", "", "waiting")
	for i := 0; i <= sqliteInboxNodeBudget; i++ {
		node("approval", fmt.Sprintf("stale-%02d", i), "waiting_approval", 1, &domain.NodeApproval{Attempt: 1, ReworkCount: 2})
	}
	node("approval", "valid", "waiting_approval", 2, &domain.NodeApproval{Attempt: 1, ReworkCount: 2})

	pageOf := func(project, kind string, seek SQLiteActionInboxSeek, canApprove bool) SQLiteActionInboxPage {
		t.Helper()
		page, err := store.ReadSQLiteActionInboxPage(t.Context(), project, kind, seek, 2, canApprove)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	all := func(project, kind string, canApprove bool) []runstore.RunActionInboxItem {
		t.Helper()
		var rows []runstore.RunActionInboxItem
		seek := SQLiteActionInboxSeek{}
		for range 20 {
			page := pageOf(project, kind, seek, canApprove)
			rows = append(rows, page.Items...)
			if page.Next == nil {
				return rows
			}
			if seek == *page.Next {
				t.Fatalf("seek repeated: %+v", seek)
			}
			seek = *page.Next
		}
		t.Fatal("seek did not terminate")
		return nil
	}
	first := pageOf("project-a", "execution_approval", SQLiteActionInboxSeek{}, true)
	if len(first.Items) != 0 || first.Next == nil || first.Next.NodeID == "" {
		t.Fatalf("stale node candidates either escaped or swallowed the continuation: %+v", first)
	}
	approvals := all("project-a", "execution_approval", true)
	if len(approvals) != 1 || approvals[0].NodeID != "valid" || approvals[0].Expected == nil ||
		approvals[0].Expected.Attempt != 2 || approvals[0].Expected.ReworkCount != 2 || approvals[0].RunRevision != 9 ||
		!slices.Equal(approvals[0].AllowedActions, []string{"open", "approve"}) {
		t.Fatalf("wrong active approval: %+v", approvals)
	}
	viewerApprovals := all("project-a", "execution_approval", false)
	if len(viewerApprovals) != 0 {
		t.Fatalf("viewer saw approval items: %+v", viewerApprovals)
	}
	first = pageOf("project-a", "failed_run", SQLiteActionInboxSeek{}, false)
	if len(first.Items) != 1 || first.Items[0].RunID != "direct-failure" || first.Next == nil || !first.Next.Legacy {
		t.Fatalf("direct lane did not preserve a legacy continuation: %+v", first)
	}
	empty := pageOf("project-a", "failed_run", *first.Next, false)
	if len(empty.Items) != 0 || empty.Next == nil || !empty.Next.Legacy || empty.Next.IssueID == "" {
		t.Fatalf("sparse Issue lane failed to advance: %+v", empty)
	}
	before := all("project-a", "failed_run", false)
	if len(before) != 4 || before[1].RunID != "legacy-failure" || before[1].Expected == nil ||
		before[1].Expected.Attempt != 3 || !slices.Equal(before[1].AllowedActions, []string{"open"}) {
		t.Fatalf("legacy failed Run: %+v", before)
	}
	exec("UPDATE issues SET project_id = 'project-b' WHERE id = 'moved'")
	a, b := all("project-a", "failed_run", false), all("project-b", "failed_run", false)
	if len(a) != 1 || a[0].RunID != "direct-failure" || len(b) != 3 || b[0].RunID != "legacy-failure" || b[1].RunID != "legacy-b-null" || b[2].RunID != "legacy-a-blank" {
		t.Fatalf("Issue move changed the wrong scope: old=%+v new=%+v", a, b)
	}
	access, found, err := store.RunAccess("legacy-failure")
	if err != nil || !found || access.ProjectID != b[0].ProjectID {
		t.Fatalf("inbox scope diverged from original Run scope: %+v %v", access, err)
	}
}

func TestSQLiteActionInboxReportsUnknownScopeAsUnavailable(t *testing.T) {
	store := sqliteInboxFixture(t)
	for _, fixture := range []struct{ insert, remove string }{
		{"INSERT INTO runs (id, status, execution_context) VALUES ('corrupt', 'failed', '{bad')", "DELETE FROM runs WHERE id = 'corrupt'"},
		{"INSERT INTO issues (id, payload) VALUES ('corrupt', '{bad')", "DELETE FROM issues WHERE id = 'corrupt'"},
	} {
		if err := store.DB.Exec(fixture.insert).Error; err != nil {
			t.Fatal(err)
		}
		if _, err := store.ReadSQLiteActionInboxPage(t.Context(), "desktop", "", SQLiteActionInboxSeek{}, 1, true); !errors.Is(err, ErrSQLiteActionInboxUnavailable) {
			t.Fatalf("unknown project scope allowed apparently complete empty page: %v", err)
		}
		if err := store.DB.Exec(fixture.remove).Error; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.ReadSQLiteActionInboxPage(t.Context(), "desktop", "", SQLiteActionInboxSeek{}, 1, true); err != nil {
		t.Fatalf("source remained degraded after corrupt scope was removed: %v", err)
	}
}
