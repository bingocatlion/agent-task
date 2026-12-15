// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
)

func (f scyllaIssueCalendarFixture) stageScheduledIssue(t *testing.T) (issuestore.CalendarLease, scyllaIssueDispatchReceipt) {
	t.Helper()
	job, err := f.primary.SaveIssueSchedule(f.ctx, f.job)
	if err != nil {
		t.Fatal(err)
	}
	head := f.head(t, job.ID)
	f.retime(t, head, head.now.Add(-5*time.Minute).Truncate(time.Minute), 0)
	f.primary.claimCursor = issueCalendarDueCursor{bucket: issueCalendarDueBucket(job.ID)}
	claimed, found, err := f.primary.ClaimIssueOccurrence(f.ctx)
	if err != nil || !found {
		t.Fatalf("claim timer occurrence: %t, %v", found, err)
	}
	lease := issuestore.CalendarLease{ID: claimed.ID, Generation: claimed.Generation}
	issue, digest, err := f.left.issues.IssueDispatchSource(f.ctx, job.IssueID, job.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.primary.PrepareIssueOccurrence(f.ctx, lease, digest, f.owner, f.workflow.Version, f.workflow.Revision); err != nil {
		t.Fatal(err)
	}
	command := issuestore.DispatchCommand{DispatchIntent: claimed.Intent, SourceDigest: digest,
		ScheduleJobID: job.ID, TriggerOrigin: "timer", Calendar: &lease}
	draft, _ := coordinatorRun("calendar-original", f.owner)
	draft.WorkflowID = f.workflow.ID
	draft.WorkflowSnapshot.ID, draft.WorkflowSnapshot.ProjectID = f.workflow.ID, job.ProjectID
	draft.WorkflowSnapshot.Version, draft.WorkflowSnapshot.Revision = f.workflow.Version, f.workflow.Revision
	draft.WorkflowSnapshot.Status, draft.Input = "published", "original calendar input"
	draft.WorkflowSnapshot.Nodes[0].Type, draft.WorkflowSnapshot.Nodes[0].ScriptLanguage = "script", "shell"
	draft.WorkflowSnapshot.Nodes[0].Script = "printf calendar"
	target := &draft.ExecutionContext
	target.IssueNumber, target.IssueID, target.TaskID = issue.Number, issue.ID, claimed.Intent.TaskID(f.workflow.ID)
	target.RunnerWorkspaceLayout, target.WorkflowID, target.WorkflowVersion = domain.RunnerWorkspaceLayoutShared, f.workflow.ID, f.workflow.Version
	link, err := f.left.checkCalendarSubmission(f.ctx, command, draft)
	if err != nil {
		t.Fatal(err)
	}
	row, receipt := f.prepareFixtureReceipt(t, f.left, command, draft)
	receipt.Calendar, receipt.Task.ScheduleJobID, receipt.Task.TriggerOrigin = &link, job.ID, "timer"
	if !receipt.valid() {
		t.Fatal("timer fixture did not create a compatible Issue receipt")
	}
	if err := f.left.stageIssueDispatchRecovery(f.ctx, receipt); err != nil {
		t.Fatal(err)
	}
	if applied, err := f.left.issues.beginIssueDispatch(f.ctx, row, receipt); err != nil || !applied {
		t.Fatalf("reserve scheduled Issue: %t, %v", applied, err)
	}
	return lease, receipt
}

func TestScyllaIssueCalendarReplaysPublishedIssueAcrossLeaseTakeover(t *testing.T) {
	f := testScyllaIssueCalendar(t)
	oldLease, reserved := f.stageScheduledIssue(t)
	if _, err := f.right.resumeIssueDispatch(f.ctx, reserved.Intent, nil); !errors.Is(err, ErrIssueCalendarPublicationPending) {
		t.Fatalf("generic Worker recovery authorized a schedule by itself: %v", err)
	}
	if _, err := f.peer.runs.RunForDispatch(reserved.Intent.ProjectID, reserved.Intent.RunDispatchKey(), reserved.Intent.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("unapproved occurrence allocated a Run: %v", err)
	}
	// Simulate the precise loss window after the native Issue and its original
	// Runner ticket publish, before the timer outcome records that receipt.
	result, err := f.left.resumeIssueDispatch(f.ctx, reserved.Intent, &oldLease)
	if err != nil || result.Task.RunID != reserved.Task.RunID || result.Task.ID != reserved.Task.ID || result.Task.TriggerOrigin != "timer" ||
		result.Task.ScheduleJobID != f.job.ID || result.Run.ExecutionContext.ScheduleJobID != "" || result.Run.Input != "original calendar input" {
		t.Fatalf("native Issue publication did not retain timer Task and ordinary Run: %+v, %v", result, err)
	}
	issue, found := f.right.issues.Issue(reserved.Intent.IssueID)
	if !found || issue.LatestTaskID != result.Task.ID {
		t.Fatal("original issue receipt was not published before interruption")
	}
	published, found, err := f.right.issues.readIssueDispatch(f.ctx, issue.ID, reserved.Intent.Key)
	if err != nil || !found || published.State != issueDispatchPublished {
		t.Fatalf("lost original published receipt: %t, %v", found, err)
	}
	queued, found, err := f.peer.queue.ReadTicket(f.ctx, f.job.RunnerID, result.Run.ID)
	if err != nil || !found || queued.State != FixedAdmissionQueued {
		t.Fatalf("publication did not create the original admission once: %+v, %v", queued, err)
	}
	unfinished := f.head(t, f.job.ID)
	f.retime(t, unfinished, oldLease.ID.DueAt, unfinished.now.Add(-time.Second).UnixMilli())
	f.successor.claimCursor = issueCalendarDueCursor{bucket: issueCalendarDueBucket(f.job.ID)}
	reclaimed, found, err := f.successor.ClaimIssueOccurrence(f.ctx)
	if err != nil || !found || reclaimed.ID != oldLease.ID || reclaimed.Generation != oldLease.Generation+1 || reclaimed.Intent != reserved.Intent {
		t.Fatalf("replacement lost original due identity: %+v, %t, %v", reclaimed, found, err)
	}
	if _, err := f.left.ReplayIssueOccurrence(f.ctx, oldLease); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("old generation completed the original timer: %v", err)
	}
	lease := issuestore.CalendarLease{ID: reclaimed.ID, Generation: reclaimed.Generation}
	if err := f.successor.FailIssueOccurrence(f.ctx, lease, "already_started"); !errors.Is(err, ErrIssueCalendarPublicationPending) {
		t.Fatalf("published receipt was replaced by a skip: %v", err)
	}
	for range 2 {
		replay, err := f.right.ReplayIssueOccurrence(f.ctx, lease)
		if err != nil || replay.Created || !reflect.DeepEqual(replay.Task, result.Task) || replay.Run.ID != result.Run.ID {
			t.Fatalf("published occurrence replay did not return original Task and Run: %+v, %v", replay, err)
		}
	}
	items, err := f.primary.ListIssueOccurrences(f.ctx, f.job.ProjectID, f.job.ID)
	if err != nil || len(items) != 1 || items[0].Status != "succeeded" || items[0].ID != reclaimed.ID ||
		items[0].TaskID != result.Task.ID || items[0].RunID != result.Run.ID {
		t.Fatalf("original outcome was not retained exactly once: %+v, %v", items, err)
	}
	after, found, err := f.left.issues.readIssueDispatch(f.ctx, issue.ID, reserved.Intent.Key)
	if err != nil || !found || !reflect.DeepEqual(after, published) {
		t.Fatalf("calendar replay rewrote the admitted Issue receipt: %t, %v", found, err)
	}
	if ticket, found, err := f.first.queue.ReadTicket(f.ctx, f.job.RunnerID, result.Run.ID); err != nil || !found || ticket != queued {
		t.Fatalf("calendar replay changed the original Runner queue receipt: %+v, %v", ticket, err)
	}
}

func TestScyllaIssueCalendarCanceledReservationCannotAllocateRun(t *testing.T) {
	f := testScyllaIssueCalendar(t)
	lease, reserved := f.stageScheduledIssue(t)
	job := f.head(t, f.job.ID).Schedule
	job.Enabled = false
	if _, err := f.successor.SaveIssueSchedule(f.ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err := f.left.ReplayIssueOccurrence(f.ctx, lease); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("old occurrence still has replay authority after disable: %v", err)
	}
	f.reconcileFixtureIssue(t, reserved.Intent.IssueID)
	receipt, found, err := f.right.issues.readIssueDispatch(f.ctx, reserved.Intent.IssueID, reserved.Intent.Key)
	if err != nil || !found || receipt.State != issueDispatchDenied || receipt.Denial != "calendar" {
		t.Fatalf("recovery did not retire the canceled Issue reservation: %t, %+v, %v", found, receipt, err)
	}
	if _, err := f.peer.runs.RunForDispatch(reserved.Intent.ProjectID, reserved.Intent.RunDispatchKey(), reserved.Intent.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("canceled calendar left a canonical Run: %v", err)
	}
	if ticket, found, err := f.peer.queue.ReadTicket(f.ctx, f.job.RunnerID, reserved.Task.RunID); err != nil || found {
		t.Fatalf("canceled calendar left a Runner ticket: %+v, %t, %v", ticket, found, err)
	}
}
