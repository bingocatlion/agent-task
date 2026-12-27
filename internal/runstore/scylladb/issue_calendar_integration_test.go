// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"agentflow/internal/cronexpr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

type scyllaIssueCalendarFixture struct {
	scyllaIssueDispatchFixture
	primary, successor *IssueCalendar
	job                issuestore.IssueSchedule
	workflow           domain.WorkflowDefinition
}

func testScyllaIssueCalendar(t *testing.T) scyllaIssueCalendarFixture {
	t.Helper()
	return openTestScyllaIssueCalendar(t, testScyllaIssueDispatches(t))
}

func openTestScyllaIssueCalendar(t *testing.T, f scyllaIssueDispatchFixture) scyllaIssueCalendarFixture {
	t.Helper()
	open := func(dispatch *IssueDispatches) *IssueCalendar {
		t.Helper()
		keyspace := strings.Trim(strings.TrimSuffix(dispatch.issues.authority, "."+issueContentTable), `"`)
		workflows, err := OpenWorkflowsRepo(f.ctx, dispatch.issues.session, keyspace, workflowstore.Lookups{})
		if err != nil {
			t.Fatal(err)
		}
		calendar, err := OpenIssueCalendar(f.ctx, dispatch.issues.session, keyspace, dispatch, workflows)
		if err != nil {
			t.Fatal(err)
		}
		return calendar
	}
	primary, successor := open(f.left), open(f.right)
	const issueID, workflowID = "calendar-native-issue", "calendar-native-workflow"
	workflow, err := primary.workflows.SaveWorkflow(domain.WorkflowDefinition{ID: workflowID, Name: "Calendar fixture",
		ProjectID: f.project.ID, Nodes: []domain.WorkflowNode{{ID: "proof", Type: "script", ScriptLanguage: "shell", Script: "printf calendar"}}})
	if err != nil {
		t.Fatal(err)
	}
	workflow, err = primary.workflows.PublishWorkflow(workflow.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.left.issues.PutIssueForScope(f.ctx, domain.Issue{ID: issueID, ProjectID: f.project.ID, WorkflowID: workflow.ID,
		Title: "Calendar fixture Issue", Status: "todo", Source: "local", AssigneeUserID: f.owner}, "", false); err != nil {
		t.Fatal(err)
	}
	return scyllaIssueCalendarFixture{scyllaIssueDispatchFixture: f, primary: primary, successor: successor, workflow: workflow,
		job: issuestore.IssueSchedule{ID: "native-calendar", ProjectID: f.project.ID, IssueID: issueID, WorkflowID: workflow.ID,
			RunnerID: coordinatorRunner, ActorID: f.actor, Cron: "* * * * *", Enabled: true}}
}

func (f scyllaIssueCalendarFixture) head(t *testing.T, id string) issueCalendarHead {
	t.Helper()
	head, found, err := f.successor.readHead(f.ctx, id)
	if err != nil || !found {
		t.Fatalf("read calendar %s: found=%t err=%v", id, found, err)
	}
	return head
}

func (f scyllaIssueCalendarFixture) retime(t *testing.T, head issueCalendarHead, due time.Time, leaseUntil int64) {
	t.Helper()
	// Only the isolated store fixture changes the time of an existing cursor.
	// It preserves the same candidate and authority protocol as an ordinary op.
	next := head
	next.Schedule.NextRunAt, next.LeaseUntilMS = due, leaseUntil
	if applied, err := f.primary.changeDue(f.ctx, head, next, nil, calendarHeadCurrent); err != nil || !applied {
		t.Fatalf("retime fixture calendar: applied=%t err=%v", applied, err)
	}
}

func TestScyllaIssueCalendarClaimsRecoverOriginalDueAndFreezeConfiguration(t *testing.T) {
	f := testScyllaIssueCalendar(t)
	job, err := f.primary.SaveIssueSchedule(f.ctx, f.job)
	if err != nil || job.Version != 1 || !job.Enabled || job.NextRunAt.IsZero() {
		t.Fatalf("save calendar: %+v, %v", job, err)
	}
	visible, err := f.successor.ListIssueSchedules(f.ctx, f.project.ID)
	if err != nil || len(visible) != 1 || visible[0] != job {
		t.Fatalf("peer project projection lost saved schedule: %+v, %v", visible, err)
	}
	before := f.head(t, job.ID)
	due := before.now.Add(-30 * time.Minute).Truncate(time.Minute)
	f.retime(t, before, due, 0)
	type claimResult struct {
		item  issuestore.IssueOccurrence
		found bool
		err   error
	}
	results := make(chan claimResult, 2)
	start := make(chan struct{})
	for _, calendar := range []*IssueCalendar{f.primary, f.successor} {
		calendar.claimCursor.bucket = issueCalendarDueBucket(job.ID)
		go func() {
			<-start
			item, found, err := calendar.ClaimIssueOccurrence(f.ctx)
			results <- claimResult{item: item, found: found, err: err}
		}()
	}
	close(start)
	var first issuestore.IssueOccurrence
	claims := 0
	for range 2 {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.found {
			first = result.item
			claims++
		}
	}
	if claims != 1 || !first.ID.DueAt.Equal(due) || first.Generation != 1 || first.Intent.Mode != "scheduled" ||
		first.Intent.ProjectID != job.ProjectID || first.Intent.IssueID != job.IssueID || first.Intent.ActorID != f.actor {
		t.Fatalf("contending Workers did not claim one original due occurrence: claims=%d item=%+v", claims, first)
	}
	_, digest, err := f.left.issues.IssueDispatchSource(f.ctx, job.IssueID, job.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	oldLease := issuestore.CalendarLease{ID: first.ID, Generation: first.Generation}
	prepared, err := f.primary.PrepareIssueOccurrence(f.ctx, oldLease, digest, f.owner, f.workflow.Version, f.workflow.Revision)
	if err != nil || prepared.SourceDigest != digest || prepared.Principal != f.owner {
		t.Fatalf("freeze source: %+v, %v", prepared, err)
	}
	claimed := f.head(t, job.ID)
	f.retime(t, claimed, due, claimed.now.Add(-time.Second).UnixMilli())
	expired := f.head(t, job.ID)
	stored, err := f.successor.currentOccurrence(f.ctx, expired)
	if err != nil {
		t.Fatal(err)
	}
	// The head version and operation are current. Expiry itself must reject
	// a delayed write at the database, even before any replacement claim.
	if applied, err := f.primary.writeCalendar(f.ctx, expired, expired, &stored, calendarLeaseLive); err != nil || applied {
		t.Fatalf("expired current generation could still mutate its occurrence: applied=%t err=%v", applied, err)
	}
	f.successor.claimCursor = issueCalendarDueCursor{bucket: issueCalendarDueBucket(job.ID)}
	taken, found, err := f.successor.ClaimIssueOccurrence(f.ctx)
	if err != nil || !found || taken.ID != first.ID || taken.Intent != first.Intent || taken.Version != first.Version ||
		taken.Generation != first.Generation+1 || taken.SourceDigest != prepared.SourceDigest || taken.Principal != prepared.Principal ||
		taken.FlowVersion != prepared.FlowVersion || taken.FlowRevision != prepared.FlowRevision {
		t.Fatalf("takeover rebuilt the timer intent or its prepared context: %+v, %t, %v", taken, found, err)
	}
	if err := f.primary.FailIssueOccurrence(f.ctx, oldLease, "already_started"); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("stale generation finished the current occurrence: %v", err)
	}
	lease := issuestore.CalendarLease{ID: taken.ID, Generation: taken.Generation}
	if _, err := f.successor.PrepareIssueOccurrence(f.ctx, lease, strings.Repeat("b", 64), f.owner,
		f.workflow.Version, f.workflow.Revision); !errors.Is(err, issuestore.ErrDispatchSourceChanged) {
		t.Fatalf("takeover replaced a prepared source: %v", err)
	}
	if err := f.successor.FailIssueOccurrence(f.ctx, lease, "already_started"); err != nil {
		t.Fatal(err)
	}
	finishedHead := f.head(t, job.ID)
	items, err := f.primary.ListIssueOccurrences(f.ctx, job.ProjectID, job.ID)
	if err != nil || len(items) != 1 || items[0].ID != first.ID || items[0].Status != "skipped" || items[0].Reason != "already_started" ||
		items[0].TaskID != "" || items[0].RunID != "" || finishedHead.LeaseUntilMS != 0 {
		t.Fatalf("terminal occurrence projection drifted: %+v, %v", items, err)
	}
	wantNext, err := cronexpr.Next(job.Cron, items[0].FinishedAt)
	if err != nil || !finishedHead.Schedule.NextRunAt.Equal(wantNext) || !wantNext.After(due.Add(20*time.Minute)) {
		t.Fatalf("expected downtime replay to coalesce elapsed slots, got %+v want=%s err=%v", finishedHead.Schedule, wantNext, err)
	}
	if err := f.successor.FailIssueOccurrence(f.ctx, lease, "already_started"); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("replayed completion rewrote the next due time: %v", err)
	}
	// Move the next occurrence into the past in order to test an edit while
	// a Worker holds it without waiting a real cron minute.
	laterDue := due.Add(time.Minute)
	f.retime(t, finishedHead, laterDue, 0)
	f.primary.claimCursor = issueCalendarDueCursor{bucket: issueCalendarDueBucket(job.ID)}
	second, found, err := f.primary.ClaimIssueOccurrence(f.ctx)
	if err != nil || !found || !second.ID.DueAt.Equal(laterDue) || second.Intent.Key == first.Intent.Key {
		t.Fatalf("next configured interval did not keep a distinct intent: %+v, %t, %v", second, found, err)
	}
	updated := job
	updated.Enabled = false
	disabled, err := f.successor.SaveIssueSchedule(f.ctx, updated)
	if err != nil || disabled.Version != 2 || disabled.Enabled || !disabled.NextRunAt.IsZero() {
		t.Fatalf("disable current schedule: %+v, %v", disabled, err)
	}
	if _, err := f.primary.SaveIssueSchedule(f.ctx, updated); !errors.Is(err, issuestore.ErrCalendarChanged) {
		t.Fatalf("stale edit changed the disabled schedule: %v", err)
	}
	secondLease := issuestore.CalendarLease{ID: second.ID, Generation: second.Generation}
	if _, err := f.primary.PrepareIssueOccurrence(f.ctx, secondLease, digest, f.owner,
		f.workflow.Version, f.workflow.Revision); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("edit preserved a superseded occurrence lease: %v", err)
	}
	items, err = f.primary.ListIssueOccurrences(f.ctx, job.ProjectID, job.ID)
	if err != nil || len(items) != 2 || items[0].ID != second.ID || items[0].Status != "canceled" ||
		items[0].Reason != "schedule_changed" || items[1].ID != first.ID || items[1].Status != "skipped" {
		t.Fatalf("calendar edit did not keep newest-first immutable outcomes: %+v, %v", items, err)
	}
	if items, err := f.successor.ListIssueOccurrences(f.ctx, "other-project", job.ID); err != nil || len(items) != 0 {
		t.Fatalf("unrelated project saw calendar history: %+v, %v", items, err)
	}
}

func TestScyllaIssueCalendarRepairsAbandonedHintsAndContinuesBoundedDueScan(t *testing.T) {
	f := testScyllaIssueCalendar(t)
	const abandoned = "calendar-abandoned-bootstrap"
	if err := f.primary.reserveScheduleID(f.ctx, abandoned, f.project.ID); err != nil {
		t.Fatal(err)
	}
	held := f.head(t, abandoned)
	if _, err := f.primary.stageCalendarProject(f.ctx, held); err != nil {
		t.Fatal(err)
	}
	if visible, err := f.successor.ListIssueSchedules(f.ctx, f.project.ID); err != nil || len(visible) != 0 {
		t.Fatalf("abandoned incomplete create appeared as a saved schedule: %+v, %v", visible, err)
	}
	bucket := issueCalendarDueBucket(abandoned)
	staleMS := held.now.Add(-5 * time.Minute).UnixMilli()
	for range issueCalendarDuePage + 2 {
		op, err := gocql.RandomUUID()
		if err != nil {
			t.Fatal(err)
		}
		candidate := issueCalendarDueCandidate{id: abandoned, project: f.project.ID, readyMS: staleMS, op: op, predecessor: held.revision}
		if err := f.primary.insertDue(f.ctx, candidate); err != nil {
			t.Fatal(err)
		}
		statement := `UPDATE ` + f.primary.due + ` SET staged_ms=? WHERE bucket=? AND ready_ms=? AND schedule_id=? AND operation_id=?`
		if err := f.primary.query(f.ctx, statement, staleMS, bucket, staleMS, abandoned, op).
			Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	job := f.job
	for i := 0; ; i++ {
		job.ID = fmt.Sprintf("calendar-healthy-%d", i)
		if issueCalendarDueBucket(job.ID) == bucket {
			break
		}
	}
	job, err := f.primary.SaveIssueSchedule(f.ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	current := f.head(t, job.ID)
	due := current.now.Add(-time.Minute).Truncate(time.Minute)
	f.retime(t, current, due, 0)
	f.successor.claimCursor = issueCalendarDueCursor{bucket: bucket}
	item, found, err := f.successor.ClaimIssueOccurrence(f.ctx)
	if err != nil || !found || item.ID.ScheduleID != job.ID || !item.ID.DueAt.Equal(due) {
		t.Fatalf("stale rows suppressed the real due schedule on the second bounded page: %+v, %t, %v", item, found, err)
	}
	if _, found, err := f.primary.readCalendarProjectHint(f.ctx, f.project.ID, abandoned); err != nil || found {
		t.Fatalf("Worker did not retire the hidden abandoned project hint: found=%t err=%v", found, err)
	}
	fenced := f.head(t, abandoned)
	if fenced.revision <= held.revision || fenced.Schedule.Version != 0 {
		t.Fatalf("Worker removed a proposal without fencing its stale head: %+v", fenced)
	}
	if applied, err := f.primary.writeCalendar(f.ctx, held, held, nil, calendarHeadCurrent); err != nil || applied {
		t.Fatalf("abandoned creator remained able to commit after directory repair: applied=%t err=%v", applied, err)
	}
	recovery := f.job
	recovery.ID = abandoned
	if saved, err := f.successor.SaveIssueSchedule(f.ctx, recovery); err != nil || saved.Version != 1 {
		t.Fatalf("same project could not retry an abandoned create: %+v, %v", saved, err)
	}
}

func TestScyllaIssueCalendarSaveChecksProjectAndRunnerScope(t *testing.T) {
	f := testScyllaIssueCalendar(t)
	if err := f.first.runners.SetRunnerSharedProjects(f.job.RunnerID, f.owner, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := f.primary.SaveIssueSchedule(f.ctx, f.job); !errors.Is(err, runstore.ErrRunTargetDenied) {
		t.Fatalf("enabled calendar accepted revoked Runner sharing: %v", err)
	}
	if _, found, err := f.successor.readHead(f.ctx, f.job.ID); err != nil || found {
		t.Fatalf("invalid target reserved a usable calendar authority: found=%t err=%v", found, err)
	}
	if err := f.first.runners.SetRunnerSharedProjects(f.job.RunnerID, f.owner, []string{f.job.ProjectID}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.primary.SaveIssueSchedule(f.ctx, f.job); err != nil {
		t.Fatal(err)
	}
	const otherProject = "calendar-different-project"
	if err := f.first.runners.projects.PutProject(domain.Project{ID: otherProject, OwnerID: f.owner, Name: "Other calendar project"}); err != nil {
		t.Fatal(err)
	}
	other := f.job
	other.ProjectID, other.ActorID, other.Enabled, other.Version = otherProject, f.owner, false, 1
	if _, err := f.successor.SaveIssueSchedule(f.ctx, other); !errors.Is(err, issuestore.ErrCalendarChanged) {
		t.Fatalf("cross-project writer overwrote a global calendar ID: %v", err)
	}
	if scheduled, err := f.successor.ListIssueSchedules(f.ctx, otherProject); err != nil || len(scheduled) != 0 {
		t.Fatalf("other project projection leaked schedule: %+v, %v", scheduled, err)
	}
}
