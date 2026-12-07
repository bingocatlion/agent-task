//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile"
	"mantis.local/mantis/openspecfile/codec"
)

func TestLiveScyllaTenantTaskCloseoutReplaysAfterEachLostReply(t *testing.T) {
	faults, first, second := liveRuntimeRaceStores(t)
	project, sideProject := setupRuntimeFixture(t, first)
	ctx := t.Context()
	if _, _, err := first.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer,
		ID: "reviewer", Name: "Reviewer", Scope: "read", Reviewer: true, Credential: testReviewerBearer}); err != nil {
		t.Fatal(err)
	}

	const initial = "## Release\r\n- [ ] 1.1 Verify the build\r\n- [x] 1.2 Keep the existing check\r\n"
	repo := storage.RuntimeRepository{ID: "closeout-repo", Project: project.Project, Remote: "example.test/team/service", OpenSpecRoot: "spec"}
	if _, err := first.LinkRuntimeRepository(ctx, project, testOwnerBearer, repo); err != nil {
		t.Fatal(err)
	}
	plan := checklistImport(t, project, "closeout", initial, false)
	plan.RepositoryID, plan.Digest = repo.ID, codec.Digest(initial)
	imported, err := first.ImportRuntimePlan(ctx, plan)
	if err != nil || len(imported) != 2 {
		t.Fatalf("could not import the checkout checklist: %v", err)
	}
	next, err := first.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "next-task"))
	if err != nil || len(next) != 1 {
		t.Fatalf("could not seed a continuation task: %v", err)
	}
	access := storage.TaskAccess{ProjectKey: project, TaskID: imported[0].ID, Credential: testAgentBearer}
	lease, err := first.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: access.TaskID, Credential: access.Credential})
	if err != nil || lease == nil {
		t.Fatalf("could not claim the imported task: %v", err)
	}
	original := storage.ActiveTaskLease{TaskAccess: access, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}
	cursor := liveProjectCursor(t, second, project)

	// Every discarded acknowledgment follows a real commit in CQL. The peer
	// advances the same tenant root through a separate project and session.
	var dropped []string
	drop := func(phase string) error {
		if _, err := second.CreateRuntimeTasks(ctx, taskBatch(sideProject, testOwnerBearer, "after-"+phase)); err != nil {
			t.Fatal(err)
		}
		dropped = append(dropped, phase)
		return context.DeadlineExceeded
	}

	prepare := storage.TaskRecoveryPreparation{TaskAccess: access, LeaseGeneration: lease.LeaseGeneration, RequestID: "prepare-closeout"}
	faults.interruptResult = func() error { return drop("prepare") }
	ticket, err := first.PrepareResumeWithReceipt(ctx, prepare)
	if err != nil || ticket.Token == "" {
		t.Fatalf("could not restore the original recovery ticket after CQL reply loss: %v", err)
	}
	if replay, err := second.PrepareResumeWithReceipt(ctx, prepare); err != nil || replay != ticket {
		t.Fatalf("other session did not recover the original ticket: %v", err)
	}
	changedPrepare := prepare
	changedPrepare.LeaseGeneration++
	_, err = second.PrepareResumeWithReceipt(ctx, changedPrepare)
	assertRuntimeFault(t, err, "CONFLICT")

	faults.interruptResult = func() error { return drop("resume") }
	resumed, err := first.Resume(ctx, access, ticket.Token)
	if err != nil || resumed == nil || resumed.Token == lease.Token || resumed.LeaseGeneration != lease.LeaseGeneration+1 {
		t.Fatalf("could not recover exactly one new lease generation: %v", err)
	}
	if replay, err := second.Resume(ctx, access, ticket.Token); err != nil || !reflect.DeepEqual(resumed, replay) {
		t.Fatalf("other session changed the redeemed lease: %v", err)
	}
	_, err = second.PrepareResumeWithReceipt(ctx, prepare)
	assertRuntimeFault(t, err, "LEASE_LOST")
	_, err = second.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: original})
	assertRuntimeFault(t, err, "LEASE_LOST")

	handoff := storage.TaskHandoff{
		ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: access, ClaimToken: resumed.Token, LeaseGeneration: resumed.LeaseGeneration},
		ToStatus:        "review", RequestID: "handoff-closeout", Note: "The build passed", ClaimNext: true,
		Snapshot: &storage.TaskSnapshot{NextStep: "Review the completed build"},
	}
	faults.interruptResult = func() error {
		err := drop("handoff")
		faults.interruptResult = func() error { return drop("continue") }
		return err
	}
	submitted, err := first.Handoff(ctx, handoff)
	if err != nil || submitted.Status != "review" || submitted.SubmissionRevision != 1 || submitted.Checkpoint == nil ||
		submitted.Next == nil || submitted.Next.TaskID != next[0].ID || submitted.Next.LeaseGeneration != 1 {
		t.Fatalf("could not recover handoff and the independent continuation: %v", err)
	}
	if replay, err := second.Handoff(ctx, handoff); err != nil || !reflect.DeepEqual(submitted, replay) {
		t.Fatalf("handoff replay changed the submission or continuation: %v", err)
	}
	_, err = second.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: handoff.ActiveTaskLease})
	assertRuntimeFault(t, err, "LEASE_LOST")

	review := storage.TaskReview{TaskAccess: access, Revision: submitted.SubmissionRevision, RequestID: "approve-closeout", Verdict: "approve"}
	_, err = second.Review(ctx, review)
	assertRuntimeFault(t, err, "FORBIDDEN")
	review.Credential = testReviewerBearer
	faults.interruptResult = func() error { return drop("review") }
	approved, err := first.Review(ctx, review)
	if err != nil || approved.Task == nil || approved.Status != "done" || approved.Task.SyncStatus != "pending" {
		t.Fatalf("approved state and its writeback intent did not commit together: %v", err)
	}
	if replay, err := second.Review(ctx, review); err != nil || !reflect.DeepEqual(replay, approved) {
		t.Fatalf("other session did not recover the original review: %v", err)
	}

	writeback := storage.TaskWritebackAccess{ProjectKey: project, Change: plan.Change, Credential: testOwnerBearer}
	pending, err := second.PendingWriteback(ctx, writeback)
	if err != nil || len(pending) != 1 || pending[0].TaskID != access.TaskID || pending[0].Source == nil ||
		pending[0].Source.Path != "spec/changes/closeout/tasks.md" {
		t.Fatalf("expected one writeback intent for the approved checklist item: %+v (%v)", pending, err)
	}
	path := filepath.Join(t.TempDir(), "tasks.md")
	changedChecklist := strings.Replace(initial, "Verify the build", "Edited locally", 1)
	if err := os.WriteFile(path, []byte(changedChecklist), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = openspecfile.PreviewWriteback(path, storage.PendingChecklistTasks(pending))
	var mismatch *openspecfile.Conflict
	if !errors.As(err, &mismatch) || len(mismatch.Mismatches) != 1 {
		t.Fatalf("expected the real checklist edit to be rejected: %v", err)
	}
	conflict := storage.TaskWritebackReport{TaskWritebackAccess: writeback, ConfirmationID: "conflict-closeout", Outcome: "conflict",
		FileSHA256: mismatch.Fingerprint, RepositoryID: repo.ID, Path: pending[0].Source.Path, Tasks: pending, Mismatches: mismatch.Mismatches}
	beforeConflict := liveProjectCursor(t, second, project)
	faults.failBefore = context.DeadlineExceeded
	unconfirmed, err := first.RecordWriteback(ctx, conflict)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed != (storage.TaskWritebackReceipt{}) || liveProjectCursor(t, second, project) != beforeConflict {
		t.Fatal("pre-commit interruption left a confirmation or project event")
	}
	_, err = second.ReadWritebackReceipt(ctx, writeback, conflict.ConfirmationID)
	assertRuntimeFault(t, err, "NOT_FOUND")
	unchanged, err := second.PendingWriteback(ctx, writeback)
	if err != nil || !reflect.DeepEqual(unchanged, pending) {
		t.Fatalf("pre-commit interruption changed the pending writeback: %+v (%v)", unchanged, err)
	}
	readTask := storage.TaskAccess{ProjectKey: project, TaskID: access.TaskID, Credential: testOwnerBearer}
	row, err := second.ReadRuntimeTask(ctx, readTask)
	if err != nil || row.SyncStatus != "pending" {
		t.Fatalf("pre-commit interruption changed task sync status: %+v (%v)", row, err)
	}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	faults.interruptResult = func() error {
		cancel()
		return drop("writeback-conflict")
	}
	unconfirmed, err = first.RecordWriteback(canceled, conflict)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed != (storage.TaskWritebackReceipt{}) {
		t.Fatal("canceled caller obtained an unconfirmed checklist result")
	}
	committedConflict, err := second.ReadWritebackReceipt(ctx, writeback, conflict.ConfirmationID)
	if err != nil || committedConflict.Receipt.Outcome != "conflict" || committedConflict.Receipt.Acknowledged != 1 ||
		!reflect.DeepEqual(committedConflict.Report.Mismatches, mismatch.Mismatches) {
		t.Fatalf("peer could not read the actual committed checklist conflict: %+v (%v)", committedConflict, err)
	}
	row, err = second.ReadRuntimeTask(ctx, readTask)
	if err != nil || row.SyncStatus != "conflict" || liveProjectCursor(t, second, project) != beforeConflict+1 {
		t.Fatalf("conflict receipt, task and event did not commit together: %+v (%v)", row, err)
	}
	pendingConflict, err := second.PendingWriteback(ctx, writeback)
	if err != nil || !reflect.DeepEqual(pendingConflict, pending) {
		t.Fatalf("committed conflict removed the pending writeback: %+v (%v)", pendingConflict, err)
	}
	if content, err := os.ReadFile(path); err != nil || string(content) != changedChecklist {
		t.Fatalf("conflict processing altered tasks.md: %v", err)
	}
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}
	edit, err := openspecfile.PreviewWriteback(path, storage.PendingChecklistTasks(pending))
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := edit.Apply(); err != nil || changed != 1 {
		t.Fatalf("expected one checklist edit, changed %d (%v)", changed, err)
	}
	report := storage.TaskWritebackReport{TaskWritebackAccess: writeback, ConfirmationID: "confirm-closeout", Outcome: "confirmed",
		FileSHA256: edit.AfterSHA256, RepositoryID: repo.ID, Path: pending[0].Source.Path, Tasks: pending}
	faults.interruptResult = func() error { return drop("writeback") }
	confirmed, err := first.RecordWriteback(ctx, report)
	if err != nil || confirmed.Acknowledged != 1 || confirmed.FileSHA256 != edit.AfterSHA256 {
		t.Fatalf("could not reconcile the writeback confirmation: %+v (%v)", confirmed, err)
	}
	saved, err := second.ReadWritebackReceipt(ctx, writeback, report.ConfirmationID)
	if err != nil || saved.Receipt != confirmed || saved.Report.Credential != "" {
		t.Fatalf("other session did not recover the sanitized confirmation: %v", err)
	}
	if replay, err := second.RecordWriteback(ctx, report); err != nil || replay != confirmed {
		t.Fatalf("explicit writeback replay did not return the same receipt: %v", err)
	}
	const operation = "freeze-closeout-receipts"
	if _, err := second.BeginTenantWriteFreeze(ctx, project.Tenant, operation); !errors.Is(err, ErrTenantWritesInFlight) {
		t.Fatalf("source freeze did not fence ambiguous publications: %v", err)
	}
	witnesses, err := second.ListTenantPublications(ctx, project.Tenant)
	if err != nil || len(witnesses) < 2 {
		t.Fatalf("expected durable publication witnesses: count=%d error=%v", len(witnesses), err)
	}
	for _, witness := range witnesses {
		pin := witness.Pin
		recovered, err := second.RecoverTenantPublicationByID(ctx, pin.Tenant, pin.ID, pin.Generation)
		if err != nil || recovered.Pin != pin {
			t.Fatalf("could not recover the original publication generation %d: %v", pin.Generation, err)
		}
	}
	freeze, err := second.BeginTenantWriteFreeze(ctx, project.Tenant, operation)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := second.EndTenantWriteFreeze(context.Background(), freeze); err != nil {
			t.Error(err)
		}
	})
	if replay, err := second.RecordWriteback(ctx, report); err != nil || replay != confirmed {
		t.Fatalf("source freeze lost the original checklist confirmation: %v", err)
	}
	if replay, err := first.RecordWriteback(ctx, conflict); err != nil || replay != committedConflict.Receipt {
		t.Fatalf("source freeze lost the original checklist conflict: %v", err)
	}
	different := report
	different.FileSHA256 = codec.Digest("changed confirmation")
	_, err = second.RecordWriteback(ctx, different)
	assertRuntimeFault(t, err, "CONFLICT")
	different = report
	different.Credential = testAgentBearer
	_, err = second.RecordWriteback(ctx, different)
	assertRuntimeFault(t, err, "FORBIDDEN")
	different = report
	different.ConfirmationID = "fresh-while-frozen"
	if _, err = second.RecordWriteback(ctx, different); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("fresh report bypassed the source freeze: %v", err)
	}
	_, err = second.ReadWritebackReceipt(ctx, writeback, different.ConfirmationID)
	assertRuntimeFault(t, err, "NOT_FOUND")
	archive, err := second.ExportFrozenTenantArchive(ctx, freeze)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(projection.Execution.Writebacks) != 2 || len(projection.Execution.PendingWritebacks) != 0 {
		t.Fatalf("frozen archive changed writeback receipts or restored the queue: %v", err)
	}
	expectedReceipts := map[string]storage.TaskWritebackReceipt{report.ConfirmationID: confirmed, conflict.ConfirmationID: committedConflict.Receipt}
	for _, exported := range projection.Execution.Writebacks {
		expected, found := expectedReceipts[exported.ConfirmationID]
		if !found || exported.Record.Report.Credential != "" || exported.Record.Receipt != expected {
			t.Fatalf("frozen archive changed checklist receipt %q", exported.ConfirmationID)
		}
		delete(expectedReceipts, exported.ConfirmationID)
	}
	if stillPending, err := second.PendingWriteback(ctx, writeback); err != nil || len(stillPending) != 0 {
		t.Fatalf("confirmed item remains in the writeback queue: %v", err)
	}
	row, err = second.ReadRuntimeTask(ctx, readTask)
	if err != nil || row.Status != "done" || row.SyncStatus != "synced" || row.Revision != submitted.SubmissionRevision {
		t.Fatalf("task is out of sync with its writeback receipt: %+v (%v)", row, err)
	}
	written, err := os.ReadFile(path)
	if err != nil || string(written) != strings.Replace(initial, "[ ] 1.1", "[x] 1.1", 1) {
		t.Fatalf("actual tasks.md changed beyond the approved marker: %q (%v)", written, err)
	}

	page, err := second.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, item := range page.Items {
		kinds = append(kinds, item.Kind)
	}
	wantEvents := []string{storage.TaskRecoveryPreparedEvent, "task_resumed", "task_handoff", "task_claimed", "review_approve", "spec_sync_conflict", "spec_synced"}
	if !slices.Equal(kinds, wantEvents) || page.Next != cursor+int64(len(wantEvents)) {
		t.Fatalf("completion events were duplicated or reordered: %v", kinds)
	}
	if want := []string{"prepare", "resume", "handoff", "continue", "review", "writeback-conflict", "writeback"}; !slices.Equal(dropped, want) {
		t.Fatalf("did not interrupt every expected CQL acknowledgment: %v", dropped)
	}
	t.Log("Canceled conflict and confirmation retained their exact receipts across sessions and a source freeze")
}

func TestLiveScyllaTenantRecoveryPreparationChecksCurrentTicketAfterReplyLoss(t *testing.T) {
	faults, first, second := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, first)
	ctx := t.Context()
	task := createLeaseTask(t, first, project)
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	lease, err := first.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: access.TaskID, Credential: access.Credential})
	if err != nil || lease == nil {
		t.Fatalf("could not claim the test task: %v", err)
	}
	cursor := liveProjectCursor(t, second, project)
	input := storage.TaskRecoveryPreparation{TaskAccess: access, LeaseGeneration: lease.LeaseGeneration, RequestID: "interrupted"}

	faults.failBefore = context.DeadlineExceeded
	unknown, err := first.PrepareResumeWithReceipt(ctx, input)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if unknown != (storage.TaskRecoveryTicket{}) || liveProjectCursor(t, second, project) != cursor {
		t.Fatal("reconciliation issued a ticket after a pre-commit interruption")
	}

	replacement := input
	replacement.RequestID = "replacement"
	var active storage.TaskRecoveryTicket
	faults.interruptResult = func() error {
		var err error
		active, err = second.PrepareResumeWithReceipt(ctx, replacement)
		if err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	stale, err := first.PrepareResumeWithReceipt(ctx, input)
	assertRuntimeFault(t, err, "LEASE_LOST")
	if stale != (storage.TaskRecoveryTicket{}) || active.Token == "" || liveProjectCursor(t, second, project) != cursor+2 {
		t.Fatal("a superseded ticket was disclosed or the reconciliation changed the project timeline")
	}
	if replay, err := first.PrepareResumeWithReceipt(ctx, replacement); err != nil || replay != active {
		t.Fatalf("replacement could not be recovered: %v", err)
	}
	if resumed, err := second.Resume(ctx, access, active.Token); err != nil || resumed == nil ||
		resumed.LeaseGeneration != lease.LeaseGeneration+1 {
		t.Fatalf("replacement did not restore the lease: %v", err)
	}
}
