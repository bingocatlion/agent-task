// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func issueDeletionFixtureActor(t *testing.T, store *IssueDispatches, id int64) issuestore.ClosureActor {
	t.Helper()
	user, found, err := store.issues.accounts.Identity(id)
	if err != nil || !found {
		t.Fatalf("fixture actor unavailable: %t, %v", found, err)
	}
	return issuestore.ClosureActor{ID: id, Login: user.LoginName, Name: user.LoginName}
}

func issueDeletionFixtureStore(t *testing.T, store *IssueDispatches) *issueExecutionDeletion {
	t.Helper()
	deletion, err := NewIssueExecutionDeletion(store.issues, store.admission, store.tasks)
	if err != nil {
		t.Fatal(err)
	}
	return deletion.(*issueExecutionDeletion)
}

func TestScyllaExecutionIssueDeletionFencesAndRetiresOwnedContent(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	left, right := issueDeletionFixtureStore(t, f.left), issueDeletionFixtureStore(t, f.right)
	owner := issueDeletionFixtureActor(t, f.left, f.owner)
	member := issueDeletionFixtureActor(t, f.left, f.actor)
	outsiderID := runnerAccount(t, f.first.runners, "issue-delete-outsider")
	outsider := issueDeletionFixtureActor(t, f.left, outsiderID)
	outsider.PlatformAdmin = true
	const issueID, imageID = "issue-delete-no-runs", "owned-issue-image"
	issue := domain.Issue{ID: issueID, ProjectID: f.project.ID, Title: "Disposable requirement", Status: "todo"}
	png := []byte("\x89PNG\r\n\x1a\nfixture")
	if err := f.left.issues.CreateIssueWithImages(issue, []issuestore.Image{{ID: imageID, Name: "proof.png", MediaType: "image/png", Data: png}}); err != nil {
		t.Fatal(err)
	}
	note := domain.IssueComment{ID: "kept-comment-key", IssueID: issueID, Body: "Disposable content"}
	if err := f.left.issues.PutCommentForScope(f.ctx, note, f.project.ID); err != nil {
		t.Fatal(err)
	}
	original, found, err := f.left.issues.issueRecord(f.ctx, issueID, issuePayload|issueImages)
	if err != nil || !found {
		t.Fatalf("fixture Issue missing: %t, %v", found, err)
	}
	manifest, err := decodeIssueImageManifest(original.images)
	if err != nil || len(manifest.Images) != 1 {
		t.Fatalf("fixture image missing: %v", err)
	}
	if _, err := left.DeleteIssueStep(f.ctx, issueID, f.project.ID, outsider, false); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("outsider or self-asserted admin could delete: %v", err)
	}
	intent, draft := f.prepareFixtureDispatch(t, issueID, "stale-before-delete", "primary", f.actor)
	oldHead, uncommitted := f.prepareFixtureReceipt(t, f.right, intent, draft)
	step, err := left.DeleteIssueStep(f.ctx, issueID, f.project.ID, member, false)
	if err != nil || step.Done {
		t.Fatalf("first step did not durably freeze owned content: %+v, %v", step, err)
	}
	if accepted, err := f.right.issues.beginIssueDispatch(f.ctx, oldHead, uncommitted); err != nil || accepted {
		t.Fatalf("stale reservation committed after deletion won the Issue head: %t, %v", accepted, err)
	}
	current, found := f.right.issues.Issue(issueID)
	if !found {
		t.Fatal("pending deletion hid the authorized detail before completion")
	}
	if _, pending, err := right.IssueDeletionState(f.ctx, current); err != nil || !pending {
		t.Fatalf("peer did not see pending deletion: %t, %v", pending, err)
	}
	late := note
	late.ID = "late-comment"
	if err := f.right.issues.PutCommentForScope(f.ctx, late, f.project.ID); !errors.Is(err, issuestore.ErrIssueDeleting) {
		t.Fatalf("late comment attached to deleting Issue: %v", err)
	}
	if err := f.right.issues.PutIssueForScope(f.ctx, current, f.project.ID, true); !errors.Is(err, issuestore.ErrIssueDeleting) {
		t.Fatalf("late Issue edit passed deletion fence: %v", err)
	}
	if _, err := f.right.issues.IssueImageForScope(f.ctx, issueID, f.project.ID, imageID); !errors.Is(err, issuestore.ErrImageNotFound) {
		t.Fatalf("detached image remained readable: %v", err)
	}
	if _, err := right.DeleteIssueStep(f.ctx, issueID, f.project.ID, owner, true); !errors.Is(err, issuestore.ErrIssueDeletionConflict) {
		t.Fatalf("another writer changed deletion parameters: %v", err)
	}
	step, err = right.DeleteIssueStep(f.ctx, issueID, f.project.ID, owner, false)
	if err != nil || !step.Done {
		t.Fatalf("second writer did not resume the original operation: %+v, %v", step, err)
	}
	completed, _, err := f.left.issues.issueRecord(f.ctx, issueID, issuePayload|issueImages)
	if err != nil || len(completed.payload) != 0 || len(completed.images) != 0 {
		t.Fatalf("completed tombstone left mutable Issue payload: %v", err)
	}
	command, err := f.left.issues.readIssueDeletion(f.ctx, completed)
	if err != nil || command.State != issueDeletionComplete || command.ActorID != member.ID || command.Force || command.FinishedMS <= 0 {
		t.Fatalf("completed receipt lost original actor and parameters: %+v, %v", command, err)
	}
	if step, err := left.DeleteIssueStep(f.ctx, issueID, f.project.ID, member, false); err != nil || !step.Done {
		t.Fatalf("exact repeat DELETE did not return original completion: %+v, %v", step, err)
	}
	if _, found := f.right.issues.Issue(issueID); found || len(f.right.issues.Comments(issueID)) != 0 {
		t.Fatal("completed Issue or comments still visible through normal storage")
	}
	if list, err := f.right.issues.ListIssues(f.ctx, f.project.ID); err != nil || len(list) != 0 {
		t.Fatalf("stale discovery row exposed a deleted Issue: %v, %v", list, err)
	}
	if err := f.right.issues.PutIssueForScope(f.ctx, issue, "", false); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("same-ID Issue was recreated: %v", err)
	}
	var count int
	query := "SELECT count(*) FROM " + f.right.issues.imageChunks + " WHERE snapshot_id=?"
	if err := f.right.issues.query(f.ctx, query, manifest.Snapshot).Consistency(gocql.LocalQuorum).Scan(&count); err != nil || count != 0 {
		t.Fatalf("owned snapshot chunks were not retired: count=%d, %v", count, err)
	}
}

func TestScyllaExecutionIssueDeletionResumesExactSettledRunTombstone(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	left, right := issueDeletionFixtureStore(t, f.left), issueDeletionFixtureStore(t, f.right)
	owner := issueDeletionFixtureActor(t, f.left, f.owner)
	member := issueDeletionFixtureActor(t, f.left, f.actor)
	const issueID = "issue-delete-settled-run"
	f.seedIssue(t, issueID)
	command, draft := f.prepareFixtureDispatch(t, issueID, "force-original-run", "primary", f.actor)
	original, err := f.left.CreateIssueDispatchedRun(f.ctx, command, draft)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := left.DeleteIssueStep(f.ctx, issueID, f.project.ID, member, true); !errors.Is(err, issuestore.ErrIssueBusy) {
		t.Fatalf("force deleted an original queued Run: %v", err)
	}
	if _, err := f.right.LookupIssueDispatch(f.ctx, command.DispatchIntent); err != nil {
		t.Fatalf("refused delete fenced legitimate replay: %v", err)
	}
	ticket := f.ticket(t, original.Run, FixedAdmissionQueued)
	settleScyllaIssueFixtureRun(t, f.ctx, f.peer.queue, f.peer.runs, ticket)
	f.reconcileFixtureIssue(t, issueID)
	if _, err := left.DeleteIssueStep(f.ctx, issueID, f.project.ID, member, false); !errors.Is(err, issuestore.ErrIssueForceRequired) {
		t.Fatalf("settled original history omitted explicit force: %v", err)
	}
	for range 3 {
		step, err := left.DeleteIssueStep(f.ctx, issueID, f.project.ID, member, true)
		if err != nil || step.Done {
			t.Fatalf("preflight did not remain staged before Run mutation: %+v, %v", step, err)
		}
	}
	row, found, err := f.right.issues.issueRecord(f.ctx, issueID, issueExecution|issueDispatch)
	if err != nil || !found || row.deletionState != issueDeletionApplying {
		t.Fatalf("peer did not see authorized apply phase: %q, %v", row.deletionState, err)
	}
	deletion, err := f.right.issues.readIssueDeletion(f.ctx, row)
	if err != nil || deletion.Count != 0 || deletion.ActorID != member.ID {
		t.Fatalf("preflight lost original deletion actor/cursor: %+v, %v", deletion, err)
	}
	link, found, err := f.right.issues.nextIssueDeletionLink(f.ctx, row, "")
	if err != nil || !found || link.RunID != original.Run.ID {
		t.Fatalf("original live linkage vanished: %+v, %v", link, err)
	}
	verified, err := right.verifyIssueDeletionRun(f.ctx, link)
	if err != nil {
		t.Fatal(err)
	}
	// Lose the response after the Run tombstone and before the independent
	// Issue cursor advances. The next writer adopts the original tombstone.
	if applied, err := f.peer.runs.tombstoneIssueRun(f.ctx, deletion, verified); err != nil || !applied {
		t.Fatalf("durable Run tombstone setup: %t, %v", applied, err)
	}
	for range 3 {
		if _, err := left.DeleteIssueStep(f.ctx, issueID, f.project.ID, owner, true); err != nil {
			t.Fatal(err)
		}
	}
	if step, err := right.DeleteIssueStep(f.ctx, issueID, f.project.ID, member, true); err != nil || !step.Done {
		t.Fatalf("another connection did not resume and finish: %+v, %v", step, err)
	}
	after, err := f.peer.runs.readDispatchCommand(f.ctx, f.project.ID, command.RunDispatchKey())
	if err != nil || after.state != commandDeleted || after.issueDeletionID != deletion.ID || after.version != verified.version+1 ||
		issueExecutionLinkFor(after) != link || after.run.Input != original.Run.Input || after.fixedAdmission == nil || after.fixedAdmission.Settled == nil ||
		*after.fixedAdmission.Settled != *verified.fixedAdmission.Settled {
		t.Fatalf("historical command or admission receipt changed on replay: version=%d state=%q err=%v", after.version, after.state, err)
	}
	if _, err := f.first.runs.RunForDispatch(f.project.ID, command.RunDispatchKey(), command.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("dispatch replay did not preserve original deleted disposition: %v", err)
	}
	stored, found, err := f.right.issues.readIssueDispatch(f.ctx, issueID, command.Key)
	if err != nil || !found || stored.Task.ID != original.Task.ID || stored.Task.RunID != original.Run.ID || stored.State != issueDispatchPublished {
		t.Fatalf("Issue tombstone changed the immutable Task receipt: %t, %v", found, err)
	}
}
