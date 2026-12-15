// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoIssueTaskReconciliationRepairsMissingAndStaleProgressAcrossWorkers(t *testing.T) {
	f, issues, api, first := newMongoIssueDispatchFixture(t)
	worker := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	original := startIssueProgressFixture(t, f.ctx, issues, api, first, "issue-repair-old")
	oldRun := settleIssueWithoutProgress(t, worker.RunsRepo, original.Run.ID, "succeeded")
	if _, err := f.runs.db.Collection(issueDispatchReceipts).UpdateOne(f.ctx, idFilter(issueDispatchIdentity(first)),
		bson.D{{Key: "$unset", Value: bson.D{{Key: "progress", Value: 1}}}}); err != nil {
		t.Fatal(err)
	}

	second := first
	second.Mode, second.Key = "rerun", "issue-repair-latest"
	second.Fingerprint = digestBytes([]byte(second.Key))
	latest := startIssueProgressFixture(t, f.ctx, issues, api, second, "issue-repair-new")
	newRun := settleIssueWithoutProgress(t, worker.RunsRepo, latest.Run.ID, "failed")
	assertIssueTaskProgress(t, f.ctx, f.runs.db, second, latest, "running")
	if issue, _ := issues.Issue(first.IssueID); issue.Status != "in_progress" || issue.LatestTaskID != latest.Task.ID {
		t.Fatalf("fixture did not reproduce the old worker's stale Issue state: %+v", issue)
	}

	start := make(chan struct{})
	type sweep struct {
		page issueTaskRepairPage
		err  error
	}
	completed := make(chan sweep, 2)
	for _, peer := range []*RunsRepo{api.RunsRepo, worker.RunsRepo} {
		go func() {
			<-start
			page, err := peer.reconcileIssueTaskProgressPage(f.ctx, nil)
			completed <- sweep{page, err}
		}()
	}
	updated := 0
	close(start)
	for range 2 {
		result := <-completed
		if result.err != nil || result.page.scanned != 2 || result.page.more {
			t.Fatalf("worker could not scan the same stable receipt page: %+v", result)
		}
		updated += result.page.repaired
	}
	if updated != 2 {
		t.Fatalf("two workers should repair each receipt once, repaired=%d", updated)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, first, original, "completed")
	assertIssueTaskProgress(t, f.ctx, f.runs.db, second, latest, "failed")
	issue, found := issues.Issue(first.IssueID)
	if !found || issue.Status != "blocked" || issue.LatestTaskID != latest.Task.ID || len(issue.Operations) != 2 ||
		issue.Operations[0].ActorUserID != first.ActorID || issue.Operations[1].ActorUserID != second.ActorID {
		t.Fatalf("repair overwrote newer Issue authority or dispatch audit: %+v", issue)
	}
	for _, fixture := range []struct {
		intent IssueDispatchIntent
		run    domain.Run
		task   domain.Task
	}{{first, oldRun, original.Task}, {second, newRun, latest.Task}} {
		replay, err := api.LookupIssueDispatch(f.ctx, fixture.intent)
		if err != nil || replay.Created || replay.Run.ID != fixture.run.ID || replay.Run.Revision != fixture.run.Revision ||
			replay.Task.ID != fixture.task.ID || replay.Task.Status != fixture.task.Status {
			t.Fatalf("repair changed frozen Run or dispatch acknowledgement: %+v %v", replay, err)
		}
	}
	// A later historical write with the same outcome moves only the Run's
	// revision. The next scan has no Task state to repair.
	settleIssueWithoutProgress(t, worker.RunsRepo, latest.Run.ID, "failed")
	if page, err := api.reconcileIssueTaskProgressPage(f.ctx, nil); err != nil || page.repaired != 0 || page.scanned != 2 {
		t.Fatalf("repeated repair wrote unchanged receipt state again: %+v %v", page, err)
	}
	var stillCompleted issueDispatchReceipt
	if err := f.runs.db.Collection(issueDispatchReceipts).FindOne(f.ctx, idFilter(issueDispatchIdentity(second))).Decode(&stillCompleted); err != nil ||
		stillCompleted.Progress == nil || stillCompleted.Progress.RunRevision != newRun.Revision {
		t.Fatalf("unchanged Task progress revision was overwritten: %+v %v", stillCompleted.Progress, err)
	}
}

func TestMongoIssueTaskReconciliationPreservesActiveNodesAndMovedIssue(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	worker := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	original := startIssueProgressFixture(t, f.ctx, issues, api, intent, "issue-repair-source")
	active := original.Run
	active.Nodes = map[string]*domain.NodeRun{"unsettled": {NodeID: "unsettled", Status: "running", Attempt: 1}}
	if err := worker.PutRun(active); err != nil {
		t.Fatal(err)
	}
	settleIssueWithoutProgress(t, worker.RunsRepo, original.Run.ID, "failed")
	if page, err := api.reconcileIssueTaskProgressPage(f.ctx, nil); err != nil || page.repaired != 0 || page.scanned != 1 {
		t.Fatalf("repair treated a running node as finished: %+v %v", page, err)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, intent, original, "running")
	issue, found := issues.Issue(intent.IssueID)
	if !found || issue.Status != "in_progress" || issue.LatestTaskID != original.Task.ID {
		t.Fatalf("repair changed an Issue whose Run still had active nodes: %+v", issue)
	}

	const destination = "issue-repair-destination"
	f.project(t, destination, 71)
	if _, err := issues.PatchIssue(intent.IssueID, func(issue *domain.Issue) error {
		issue.ProjectID, issue.Status = destination, "todo"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	settled := settleIssueWithoutProgress(t, worker.RunsRepo, original.Run.ID, "failed", "unsettled")
	if page, err := api.reconcileIssueTaskProgressPage(f.ctx, nil); err != nil || page.repaired != 1 || page.scanned != 1 {
		t.Fatalf("settled source Task did not reconcile after move: %+v %v", page, err)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, intent, original, "failed")
	issue, found = issues.Issue(intent.IssueID)
	if !found || issue.ProjectID != destination || issue.Status != "todo" || issue.LatestTaskID != original.Task.ID {
		t.Fatalf("the original Run's delayed progress changed the moved Issue: %+v", issue)
	}
	if read, ok := api.RunState(original.Run.ID); !ok || read.Revision != settled.Revision {
		t.Fatalf("repair changed the original Run's revision: %+v", read)
	}
}

func TestMongoIssueTaskReconciliationPagesAndSkipsMissingRuns(t *testing.T) {
	f, _, api, intent := newMongoIssueDispatchFixture(t)
	receipts := f.runs.db.Collection(issueDispatchReceipts)
	for i := range issueTaskRepairPageSize + 2 {
		row := issueDispatchReceipt{ID: issueDispatchID{IssueID: intent.IssueID, Key: fmt.Sprintf("old-key-%03d", i)},
			TaskID: fmt.Sprintf("old-task-%03d", i), RunID: fmt.Sprintf("unverifiable-run-%03d", i), Lane: "rerun"}
		if _, err := receipts.InsertOne(f.ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	first, err := api.reconcileIssueTaskProgressPage(f.ctx, nil)
	if err != nil || !first.more || first.after == nil || first.scanned != issueTaskRepairPageSize || first.missing != first.scanned || first.repaired != 0 {
		t.Fatalf("expected bounded receipt scan with no inferred terminal outcome: %+v %v", first, err)
	}
	cancelled, cancel := context.WithCancel(f.ctx)
	cancel()
	if _, err := api.reconcileIssueTaskProgressPage(cancelled, first.after); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled scan continued toward another transaction: %v", err)
	}
	last, err := api.reconcileIssueTaskProgressPage(f.ctx, first.after)
	if err != nil || last.more || last.scanned != 2 || last.missing != 2 || last.repaired != 0 {
		t.Fatalf("continuation skipped or rewrote historical receipt records: %+v %v", last, err)
	}
	requireCount(t, f.ctx, receipts, bson.D{{Key: "progress", Value: bson.D{{Key: "$exists", Value: true}}}}, 0)
}

// Simulate the v18 write path before Task progress was projected. It commits
// the original Run's status and revision while leaving the Issue receipt alone.
func settleIssueWithoutProgress(t *testing.T, runs *RunsRepo, runID, status string, nodes ...string) domain.Run {
	t.Helper()
	current, err := runs.mutateRun(runID, func(ctx context.Context, snapshot runSnapshot, run domain.Run) (domain.Run, error) {
		current := run
		run.Status, run.Revision, run.UpdatedAt = status, run.Revision+1, snapshot.LeaseState.LeaseReadAt
		if status == "succeeded" {
			run.AdmissionState = "released"
		}
		if len(nodes) != 0 {
			if err := runs.loadRunEntries(ctx, &run, snapshot, nodesOnly); err != nil {
				return domain.Run{}, err
			}
			for _, id := range nodes {
				node := run.Nodes[id]
				if node == nil {
					return domain.Run{}, fmt.Errorf("fixture node %q missing", id)
				}
				node.Status = status
				node.FinishedAt = run.UpdatedAt
			}
			if _, err := runs.writeRunEntries(ctx, snapshot, current, &run); err != nil {
				return domain.Run{}, err
			}
		}
		return run, runs.writeSnapshot(ctx, run, bson.D{{Key: "write_revision", Value: run.Revision}})
	})
	if err != nil {
		t.Fatal(err)
	}
	return current
}
