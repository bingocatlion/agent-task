// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func failureRequest(item runstore.RunActionInboxItem) runstore.RunFailureAcknowledgement {
	return runstore.RunFailureAcknowledgement{
		ProjectID: item.ProjectID, FailureID: item.FailureID, NodeID: item.NodeID, Expected: item.Expected,
		RunRevision: &item.RunRevision, ExecutionGeneration: &item.ExecutionGeneration,
	}
}

func TestSQLiteFailedAttemptAcknowledgementRemovesOnlyCurrentProjectItem(t *testing.T) {
	store := sqliteInboxFixture(t)
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	actor := func(login string) domain.User {
		t.Helper()
		user, err := store.RefreshIdentity(domain.User{LoginName: login})
		must(err)
		return user
	}
	owner, peer, viewer, ownerB := actor("failure-owner"), actor("failure-peer"), actor("failure-viewer"), actor("failure-owner-b")
	const projectA, projectB = "failed-project-a", "failed-project-b"
	must(store.PutProject(domain.Project{ID: projectA, Name: "Failed Run Project A", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: peer.ID, Role: domain.ProjectRoleMember}, {UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}))
	must(store.PutProject(domain.Project{ID: projectB, Name: "Failed Run Project B", OwnerID: ownerB.ID}))
	must(store.DB.Exec(`INSERT INTO issues (id, project_id, payload) VALUES ('moved-failure', ?, '{}')`, projectA).Error)
	run := domain.Run{ID: "linked-failure", Status: "failed", ExecutionContext: domain.TelemetryContext{IssueID: "moved-failure"},
		Nodes: map[string]*domain.NodeRun{"compile": {NodeID: "compile", Status: "failed", Attempt: 2, ReworkCount: 1}}}
	must(store.PutRun(run))
	// Admission stamps new Runs. Restore a pre-admission legacy row so this
	// fixture follows the linked Issue, not the previously frozen project.
	must(store.DB.Exec(`UPDATE runs SET execution_context = json_remove(execution_context, '$.projectId'),
		quota_project_id = NULL WHERE id = ?`, run.ID).Error)
	list := func(project string, user domain.User) []runstore.RunActionInboxItem {
		t.Helper()
		var items []runstore.RunActionInboxItem
		seek := SQLiteActionInboxSeek{}
		for range 8 {
			page, err := store.ReadSQLiteActionInboxPageFor(ctx, project, "failed_run", seek, 2, true, user)
			must(err)
			items = append(items, page.Items...)
			if page.Next == nil {
				return items
			}
			seek = *page.Next
		}
		t.Fatal("inbox seek did not terminate")
		return nil
	}
	items := list(projectA, owner)
	if len(items) != 1 || items[0].Expected == nil || items[0].Expected.Attempt != 2 || items[0].FailureID == "" ||
		!slices.Contains(items[0].AllowedActions, "acknowledge_failure") {
		t.Fatalf("initial failed attempt: %+v", items)
	}
	want := failureRequest(items[0])
	if _, err := store.AcknowledgeSQLiteRunFailure(ctx, run.ID, viewer, want); !errors.Is(err, runstore.ErrRunFailureForbidden) {
		t.Fatalf("viewer acknowledged failure: %v", err)
	}
	must(store.DB.Exec("UPDATE runs SET revision = revision + 1 WHERE id = ?", run.ID).Error)
	if _, err := store.AcknowledgeSQLiteRunFailure(ctx, run.ID, owner, want); !errors.Is(err, runstore.ErrRunFailureStale) {
		t.Fatalf("obsolete first write was accepted: %v", err)
	}
	want = failureRequest(list(projectA, owner)[0])
	first, err := store.AcknowledgeSQLiteRunFailure(ctx, run.ID, owner, want)
	must(err)
	if first.FailureID != want.FailureID || first.AcknowledgedAt.IsZero() {
		t.Fatalf("incorrect first receipt: %+v", first)
	}
	must(store.DB.Exec("UPDATE runs SET revision = revision + 1 WHERE id = ?", run.ID).Error)
	for _, writer := range []domain.User{owner, peer} {
		receipt, err := store.AcknowledgeSQLiteRunFailure(ctx, run.ID, writer, want)
		if err != nil || receipt != first {
			t.Fatalf("lost exact acknowledgement on replay: %+v %v", receipt, err)
		}
	}
	if len(list(projectA, viewer)) != 0 {
		t.Fatal("project failure was still pending for a viewer after acknowledgement")
	}
	stored, err := store.RunWithNodes(run.ID)
	must(err)
	if stored.Status != "failed" || stored.Nodes["compile"].Attempt != 2 || stored.ExecutionContext.ProjectID != "" {
		t.Fatalf("acknowledgement changed original Run evidence: %+v", stored)
	}

	must(store.DB.Exec("UPDATE project_members SET role = 'viewer' WHERE project_id = ? AND user_id = ?", projectA, peer.ID).Error)
	if _, err := store.AcknowledgeSQLiteRunFailure(ctx, run.ID, peer, want); !errors.Is(err, runstore.ErrRunFailureForbidden) {
		t.Fatalf("revoked writer replay returned a receipt: %v", err)
	}
	must(store.DB.Exec("UPDATE issues SET project_id = ? WHERE id = 'moved-failure'", projectB).Error)
	if _, err := store.AcknowledgeSQLiteRunFailure(ctx, run.ID, owner, want); !errors.Is(err, runstore.ErrRunFailureForbidden) {
		t.Fatalf("old scope replay returned a receipt: %v", err)
	}
	moved := list(projectB, ownerB)
	if len(moved) != 1 || moved[0].FailureID != first.FailureID || len(list(projectA, owner)) != 0 {
		t.Fatalf("old project receipt hid a newly scoped failure: %+v", moved)
	}
	want = failureRequest(moved[0])
	_, err = store.AcknowledgeSQLiteRunFailure(ctx, run.ID, ownerB, want)
	must(err)

	sibling := domain.NodeRun{NodeID: "zz-sibling", Status: "failed", Attempt: 1}
	siblingJSON, err := json.Marshal(sibling)
	must(err)
	must(store.DB.Exec("INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES (?, ?, ?, ?, ?)",
		run.ID, sibling.NodeID, sibling.Status, sibling.Attempt, siblingJSON).Error)
	withSibling := list(projectB, ownerB)
	if len(withSibling) != 1 || withSibling[0].NodeID != "compile" || withSibling[0].FailureID == want.FailureID {
		t.Fatalf("new failed sibling was hidden by the receipt for an earlier displayed node: %+v", withSibling)
	}

	node := stored.Nodes["compile"]
	node.Attempt++
	payload, err := json.Marshal(node)
	must(err)
	must(store.DB.Exec("UPDATE run_nodes SET attempt = ?, payload = ? WHERE run_id = ? AND node_id = 'compile'", node.Attempt, payload, run.ID).Error)
	next := list(projectB, ownerB)
	if len(next) != 1 || next[0].FailureID == withSibling[0].FailureID || next[0].ExecutionGeneration != *want.ExecutionGeneration ||
		next[0].Expected.Attempt != 3 {
		t.Fatalf("same-generation new node attempt hidden: %+v", next)
	}
	if _, err := store.AcknowledgeSQLiteRunFailure(ctx, run.ID, ownerB, want); !errors.Is(err, runstore.ErrRunFailureStale) {
		t.Fatalf("old node attempt was accepted: %v", err)
	}
	want = failureRequest(next[0])
	_, err = store.AcknowledgeSQLiteRunFailure(ctx, run.ID, ownerB, want)
	must(err)
	node.ReworkCount++
	payload, err = json.Marshal(node)
	must(err)
	must(store.DB.Exec("UPDATE run_nodes SET payload = ? WHERE run_id = ? AND node_id = 'compile'", payload, run.ID).Error)
	next = list(projectB, ownerB)
	if len(next) != 1 || next[0].Expected.ReworkCount != 2 || next[0].Expected.Attempt != 3 {
		t.Fatalf("same-generation rework did not resurface: %+v", next)
	}
	must(store.DB.Exec("UPDATE runs SET status = 'running', revision = revision + 1 WHERE id = ?", run.ID).Error)
	must(store.DB.Exec("UPDATE runs SET status = 'failed', revision = revision + 1 WHERE id = ?", run.ID).Error)
	next = list(projectB, ownerB)
	if len(next) != 1 || next[0].FailureID == first.FailureID || next[0].ExecutionGeneration != *want.ExecutionGeneration {
		t.Fatalf("same-generation rerun reused its episode: %+v", next)
	}
	want = failureRequest(next[0])
	must(store.DB.Exec("UPDATE runs SET execution_generation = execution_generation + 1 WHERE id = ?", run.ID).Error)
	next = list(projectB, ownerB)
	if len(next) != 1 || next[0].FailureID == want.FailureID || next[0].ExecutionGeneration == *want.ExecutionGeneration {
		t.Fatalf("new Runner generation reused its episode: %+v", next)
	}
	if _, err := store.AcknowledgeSQLiteRunFailure(ctx, run.ID, ownerB, want); !errors.Is(err, runstore.ErrRunFailureStale) {
		t.Fatalf("old generation was accepted: %v", err)
	}
	var history int64
	must(store.DB.Table("execution_run_failure_acknowledgements").Where("run_id = ?", run.ID).Count(&history).Error)
	if history != 3 {
		t.Fatalf("receipt history was lost or duplicated: %d", history)
	}
}

func TestSQLiteAcknowledgedFailuresAdvanceWithinScanBudget(t *testing.T) {
	store := sqliteInboxFixture(t)
	ctx := t.Context()
	actor, err := store.RefreshIdentity(domain.User{LoginName: "failure-pagination-owner"})
	if err != nil {
		t.Fatal(err)
	}
	const project = "failure-pagination-project"
	if err := store.PutProject(domain.Project{ID: project, Name: project, OwnerID: actor.ID}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= sqliteInboxRunBudget+1; i++ {
		run := domain.Run{ID: fmt.Sprintf("run-%04d", i), Status: "failed", ExecutionContext: domain.TelemetryContext{ProjectID: project}}
		if err := store.PutRun(run); err != nil {
			t.Fatal(err)
		}
	}
	const prefill = `INSERT INTO execution_run_failure_acknowledgements
		(project_id, run_id, failure_id, node_id, node_attempt, rework_count, actor_id, execution_generation, run_revision, acknowledged_at)
		SELECT ?, run_id, failure_id, '', 0, 0, ?, execution_generation, 0, '2026-12-01T00:00:00Z'
		FROM execution_run_failure_episodes WHERE run_id <> 'run-0000'`
	if err := store.DB.Exec(prefill, project, actor.ID).Error; err != nil {
		t.Fatal(err)
	}
	first, err := store.ReadSQLiteActionInboxPageFor(ctx, project, "failed_run", SQLiteActionInboxSeek{}, 1, true, actor)
	if err != nil || first.Next == nil || len(first.Items) != 0 {
		t.Fatalf("unbounded or prematurely terminal first page: %+v %v", first, err)
	}
	second, err := store.ReadSQLiteActionInboxPageFor(ctx, project, "failed_run", *first.Next, 1, true, actor)
	if err != nil || len(second.Items) != 1 || second.Items[0].RunID != "run-0000" || second.Items[0].NodeID != "" || second.Items[0].Expected != nil {
		t.Fatalf("older nodeless failure lost after acknowledged rows: %+v %v", second, err)
	}
	want := failureRequest(second.Items[0])
	var path string
	if err := store.DB.Raw("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&path).Error; err != nil {
		t.Fatal(err)
	}
	peer, err := OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	stores := []*Store{store, peer}
	var group sync.WaitGroup
	receipts := make([]runstore.RunFailureReceipt, 2)
	errs := make([]error, len(receipts))
	for i := range receipts {
		group.Go(func() { receipts[i], errs[i] = stores[i].AcknowledgeSQLiteRunFailure(ctx, "run-0000", actor, want) })
	}
	group.Wait()
	if errs[0] != nil || errs[1] != nil || receipts[0] != receipts[1] || receipts[0].AcknowledgedAt.IsZero() {
		t.Fatalf("duplicate acknowledgement did not converge: %+v %v", receipts, errs)
	}
}
