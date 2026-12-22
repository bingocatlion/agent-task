// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/runstore"
	"gorm.io/gorm"
)

const postgresInboxFixtureEnv = "MANTIS_EXECUTION_TEST_POSTGRES_ACTION_INBOX_DSN"

func TestPostgresActionInboxTracksLiveIssueScopeAndNodeAttempts(t *testing.T) {
	store := requireArchiveSQLStore(t, openPostgresContractFixture(t, postgresInboxFixtureEnv))
	ctx := t.Context()
	exec := func(query string, args ...any) {
		t.Helper()
		if err := store.DB.WithContext(ctx).Exec(query, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO mantis_execution.issues (id,project_id,payload)
		VALUES ('inbox-moved','', '{"projectId":"inbox-a"}'),
		('inbox-unscoped',' ', '{"projectId":"inbox-a"}')`)
	for _, run := range []struct{ id, status, context string }{
		{"inbox-direct", "failed", `{"projectId":"\u00a0inbox-a\u3000","issueId":"inbox-moved"}`},
		{"inbox-legacy-trimmed", "failed", `{"projectId":"\u00a0\u2006","issueId":"inbox-moved"}`},
		{"inbox-legacy-null", "failed", `{"projectId":null,"issueId":"inbox-moved"}`},
		{"inbox-legacy-literal", "failed", `{"projectId":"null","issueId":"inbox-moved"}`},
		{"inbox-legacy-missing", "failed", `{"issueId":"inbox-moved"}`},
		{"inbox-unscoped-failure", "failed", `{"issueId":"inbox-unscoped"}`},
		{"inbox-other-failure", "failed", `{"projectId":"inbox-b","issueId":"inbox-moved"}`},
		{"inbox-approval", "waiting", `{"projectId":"inbox-a"}`},
	} {
		exec(`INSERT INTO mantis_execution.runs(id,status,revision,execution_generation,execution_context,snapshot,created_at,updated_at)
			VALUES (?, ?, 9, 4, ?::jsonb, '{}', clock_timestamp(), clock_timestamp())`, run.id, run.status, run.context)
	}
	exec(`INSERT INTO mantis_execution.run_nodes(run_id,node_id,status,attempt,payload)
		SELECT 'inbox-approval', 'closed-' || lpad(i::text,2,'0'), 'waiting_approval', 1,
			'{"status":"waiting_approval","attempt":1,"reworkCount":2,"approval":{"attempt":1,"reworkCount":2}}'::jsonb
		FROM generate_series(1,?) i`, sqliteInboxNodeBudget+1)
	exec(`INSERT INTO mantis_execution.run_nodes(run_id,node_id,status,attempt,payload) VALUES
		('inbox-approval','stale-row','waiting_approval',2,'{"status":"waiting_approval","attempt":1,"reworkCount":2}'),
		('inbox-approval','stale-status','waiting_approval',2,'{"status":"succeeded","attempt":2,"reworkCount":2}'),
		('inbox-approval','stale-range','waiting_approval',2,'{"status":"waiting_approval","attempt":2,"reworkCount":9223372036854775808}'),
		('inbox-approval','stale-type','waiting_approval',2,'{"status":"waiting_approval","attempt":2,"reworkCount":"2"}'),
		('inbox-approval','valid','waiting_approval',2,'{"status":"waiting_approval","attempt":2,"reworkCount":2,"output":"private"}'),
		('inbox-legacy-null','compile','failed',3,'{"status":"failed","attempt":3,"reworkCount":2}')`)

	read := func(project, kind string, canApprove bool) []runstore.RunActionInboxItem {
		t.Helper()
		seek := PostgresActionInboxSeek{}
		seen := map[PostgresActionInboxSeek]bool{}
		var out []runstore.RunActionInboxItem
		for range 24 {
			page, err := store.ReadPostgresActionInboxPage(ctx, project, kind, seek, 2, canApprove)
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Items) > 2 {
				t.Fatalf("page exceeded requested size: %+v", page)
			}
			for _, item := range page.Items {
				access, found, err := store.RunAccess(item.RunID)
				if err != nil || !found || access.ProjectID != project || item.ProjectID != project {
					t.Fatalf("inbox scope diverged from live RunAccess: %+v %+v (%v)", item, access, err)
				}
			}
			out = append(out, page.Items...)
			if page.Next == nil {
				return out
			}
			seek = *page.Next
			if seen[seek] {
				t.Fatalf("inbox repeated a seek: %+v", seek)
			}
			seen[seek] = true
		}
		t.Fatal("bounded seek did not terminate")
		return nil
	}
	approvals := read("inbox-a", "execution_approval", true)
	if len(approvals) != 1 || approvals[0].NodeID != "valid" || approvals[0].Expected == nil || approvals[0].Expected.Attempt != 2 ||
		approvals[0].Expected.ReworkCount != 2 || approvals[0].RunRevision != 9 || approvals[0].ExecutionGeneration != 4 ||
		!slices.Equal(approvals[0].AllowedActions, []string{"open", "approve"}) {
		t.Fatalf("unexpected actionable attempt: %+v", approvals)
	}
	if rows := read("inbox-a", "execution_approval", false); len(rows) != 0 {
		t.Fatalf("approval appeared for an unauthorized role: %+v", rows)
	}
	ids := func(rows []runstore.RunActionInboxItem) []string {
		out := make([]string, 0, len(rows))
		for _, item := range rows {
			out = append(out, item.RunID)
			if !slices.Equal(item.AllowedActions, []string{"open"}) {
				t.Fatalf("PostgreSQL failure advertised a mutation: %+v", item)
			}
		}
		return out
	}
	before := read("inbox-a", "failed_run", false)
	if got := ids(before); !slices.Equal(got, []string{"inbox-direct", "inbox-legacy-trimmed", "inbox-legacy-null", "inbox-legacy-missing", "inbox-legacy-literal"}) {
		t.Fatalf("direct and fallback lanes diverged from canonical scope: %v", got)
	}
	if before[2].NodeID != "compile" || before[2].Expected == nil || before[2].Expected.Attempt != 3 {
		t.Fatalf("failed node address was not tied to its attempt: %+v", before[2])
	}
	exec(`UPDATE mantis_execution.issues SET project_id = 'inbox-b' WHERE id = 'inbox-moved'`)
	if got := ids(read("inbox-a", "failed_run", false)); !slices.Equal(got, []string{"inbox-direct"}) {
		t.Fatalf("Issue move removed a directly stamped Run or retained an obsolete fallback: %v", got)
	}
	if got := ids(read("inbox-b", "failed_run", true)); !slices.Equal(got,
		[]string{"inbox-other-failure", "inbox-legacy-trimmed", "inbox-legacy-null", "inbox-legacy-missing", "inbox-legacy-literal"}) {
		t.Fatalf("the moved legacy Run lane was incomplete or exposed mutation: %v", got)
	}
}

func TestPostgresActionInboxOrderedSeeksUseReleaseIndexes(t *testing.T) {
	store := requireArchiveSQLStore(t, openPostgresContractFixture(t, postgresInboxFixtureEnv))
	ctx := t.Context()
	seed := []string{
		`INSERT INTO mantis_execution.issues(id,project_id,payload) SELECT 'seek-issue-' || n,
			'seek-project-' || n % 128, '{}'::jsonb FROM generate_series(1,3072) n`,
		`INSERT INTO mantis_execution.runs(id,status,execution_context) SELECT 'seek-run-' || n,'failed',
			CASE WHEN n % 2 = 0 THEN jsonb_build_object('projectId','seek-project-' || n % 128)
			ELSE jsonb_build_object('issueId','seek-issue-' || (n % 128 + 1)) END FROM generate_series(1,3072) n`,
		`INSERT INTO mantis_execution.run_nodes(run_id,node_id,status,attempt,payload) SELECT 'seek-run-' || n % 128,
			'seek-node-' || n, CASE WHEN n % 10 = 0 THEN 'failed' WHEN n % 10 = 1 THEN 'waiting_approval' ELSE 'succeeded' END, 1,
			jsonb_build_object('status','waiting_approval','attempt',1,'reworkCount',0) FROM generate_series(1,3072) n`,
	}
	for _, query := range seed {
		if err := store.DB.WithContext(ctx).Exec(query).Error; err != nil {
			t.Fatal(err)
		}
	}
	err := store.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Test-only diagnostics isolate whether each exact query admits the
		// ordered plan even when the fresh fixture's statistics are empty.
		if err := tx.Exec("SET LOCAL enable_seqscan = off").Error; err != nil {
			return err
		}
		if err := tx.Exec("SET LOCAL enable_bitmapscan = off").Error; err != nil {
			return err
		}
		return assertPostgresInboxExplain(ctx, tx)
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
}

func assertPostgresInboxExplain(ctx context.Context, tx *gorm.DB) error {
	tests := []struct {
		query, index string
		args         []any
	}{
		{postgresInboxDirectSeek + " AND " + postgresInboxRunOrderKey + " < ? ORDER BY " + postgresInboxRunOrderKey + " DESC LIMIT ?",
			"idx_execution_inbox_direct", []any{"seek-project-6", "seek-run-900", 13}},
		{postgresInboxLegacySeek + " AND " + postgresInboxRunOrderKey + " <= ? ORDER BY " + postgresInboxRunOrderKey + " DESC LIMIT ?",
			"idx_execution_inbox_legacy", []any{"seek-issue-6", "seek-run-900", 13}},
		{postgresInboxIssueSeek + " AND " + postgresInboxIssueOrderKey + " > ? ORDER BY " + postgresInboxIssueOrderKey + " LIMIT ?",
			"idx_execution_inbox_issue_scope", []any{"seek-project-6", "seek-issue-5", 7}},
		{postgresInboxApprovalSeek, "idx_execution_inbox_approval_node", []any{"seek-run-5", "seek-node-20", 17}},
		{postgresInboxFailureNode, "idx_execution_inbox_failed_node", []any{"seek-run-6"}},
	}
	for _, test := range tests {
		var plan string
		if err := tx.WithContext(ctx).Raw("EXPLAIN (FORMAT JSON) "+test.query, test.args...).Row().Scan(&plan); err != nil {
			return err
		}
		if !strings.Contains(plan, `"Index Name": "`+test.index+`"`) || !strings.Contains(plan, `"Index Cond":`) ||
			strings.Contains(plan, `"Node Type": "Sort"`) || strings.Contains(plan, `"Node Type": "Seq Scan"`) {
			return fmt.Errorf("query cannot use its bounded ordered seek for %s: %s", test.index, plan)
		}
	}
	return nil
}
