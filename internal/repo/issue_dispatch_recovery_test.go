// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"reflect"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectstore"
)

func TestSQLIssueDispatchRecoveryRelinksOriginalRun(t *testing.T) {
	for _, status := range []string{"queued", "waiting", "succeeded", "failed", "cancelled"} {
		t.Run(status, func(t *testing.T) {
			store, peer, recovery, req, reservation, run := newSQLIssueDispatchRecoveryFixture(t)
			run.Status = status
			if err := store.PutRun(run); err != nil {
				t.Fatal(err)
			}
			beforeRun, found := store.Run(run.ID)
			if !found {
				t.Fatal("fixture original Run was not persisted")
			}
			beforeIssue, found := store.Issue(req.IssueID)
			if !found {
				t.Fatal("fixture Issue was not persisted")
			}
			checkArchive := func() projectstore.ArchiveResult {
				t.Helper()
				result, err := archiveCommandFor(t, store).ArchiveProject(t.Context(), projectstore.ArchiveRequest{
					ProjectID: req.ProjectID, ActorID: req.ActorID, At: time.Now(),
				})
				if err != nil {
					t.Fatal(err)
				}
				return result
			}
			if result := checkArchive(); result.Work.IssueReservations != 1 || result.Project.ArchivedAt != nil {
				t.Fatalf("unlinked reservation did not block archive: %+v", result)
			}
			// A child inherits the TaskID but cannot be the original dispatched Run.
			child := run
			child.ID = "recovery-child"
			child.ExecutionContext.RunID = child.ID
			child.ExecutionContext.ParentRunID = run.ID
			child.Status = "succeeded"
			child.Events = nil
			if err := peer.PutRun(child); err != nil {
				t.Fatal(err)
			}
			type reply struct {
				task domain.Task
				err  error
			}
			other, ok := NewSQLIssueDispatchReservationRecovery(peer.ProjectsRepo, peer.IssuesRepo, peer.RunsRepo)
			if !ok {
				t.Fatal("peer recovery unavailable")
			}
			start := make(chan struct{})
			replies := make(chan reply, 2)
			for _, replica := range []issuestore.DispatchReservationRecovery{recovery, other} {
				go func(recovery issuestore.DispatchReservationRecovery) {
					<-start
					task, err := recovery.RecoverIssueDispatchReservation(t.Context(), req)
					replies <- reply{task: task, err: err}
				}(replica)
			}
			close(start)
			first, second := <-replies, <-replies
			if first.err != nil || second.err != nil || !reflect.DeepEqual(first.task, second.task) {
				t.Fatalf("recovery did not produce one stable link: %+v / %+v", first, second)
			}
			bound := first.task
			if bound.ID != reservation.ID || bound.RunID != run.ID || bound.Status != issuestore.TaskStatusFromRun(status) ||
				bound.DispatchMode != reservation.DispatchMode || bound.ScheduleJobID != reservation.ScheduleJobID ||
				!bound.CreatedAt.Equal(reservation.CreatedAt) || !reflect.DeepEqual(bound.Repository, run.Repository) {
				t.Fatalf("recovery replaced or lost original dispatch fields: %+v", bound)
			}
			afterRun, found := peer.Run(run.ID)
			if !found || !reflect.DeepEqual(afterRun, beforeRun) {
				t.Fatal("recovery changed original Run, events, or revision")
			}
			afterIssue, found := peer.Issue(req.IssueID)
			if !found || !reflect.DeepEqual(afterIssue, beforeIssue) || !peer.IssueHasTaskForWorkflow(req.IssueID, reservation.WorkflowID) {
				t.Fatal("recovery changed the Issue or restored already used first-dispatch eligibility")
			}
			result := checkArchive()
			if result.Work.IssueReservations != 0 {
				t.Fatalf("relinked reservation still blocks archive: %+v", result)
			}
			if terminal := domain.TerminalRunStatus(status); terminal != (result.Project.ArchivedAt != nil) {
				t.Fatalf("archive did not follow existing Run state %s: %+v", status, result)
			}
		})
	}
}

func TestSQLIssueDispatchRecoveryRejectsUnprovenReservations(t *testing.T) {
	for _, mismatch := range []string{"no_run", "two_runs", "other_project", "other_issue", "other_workflow", "free_collaboration", "closed_task", "child_only", "unknown_status"} {
		t.Run(mismatch, func(t *testing.T) {
			store, peer, recovery, req, task, run := newSQLIssueDispatchRecoveryFixture(t)
			switch mismatch {
			case "two_runs":
				other := run
				other.ID = "recovery-duplicate"
				other.ExecutionContext.RunID = other.ID
				other.Events = nil
				if err := store.PutRun(other); err != nil {
					t.Fatal(err)
				}
			case "other_project":
				run.ExecutionContext.ProjectID = "different-project"
			case "other_issue":
				run.ExecutionContext.IssueID = "different-issue"
			case "other_workflow":
				run.WorkflowID = "different-workflow"
				run.ExecutionContext.WorkflowID = run.WorkflowID
			case "free_collaboration":
				task.WorkflowID = domain.FreeCollaborationWorkflowID
				run.WorkflowID, run.ExecutionContext.WorkflowID = task.WorkflowID, task.WorkflowID
				if err := store.PutTask(task); err != nil {
					t.Fatal(err)
				}
			case "closed_task":
				if err := store.UpdateTaskStatus(task, "cancelled"); err != nil {
					t.Fatal(err)
				}
			case "child_only":
				run.ExecutionContext.ParentRunID = "different-root"
			case "unknown_status":
				run.Status = "unrecognized"
			}
			if mismatch != "no_run" {
				if err := store.PutRun(run); err != nil {
					t.Fatal(err)
				}
			}
			before, _ := store.Task(task.ID)
			_, err := recovery.RecoverIssueDispatchReservation(t.Context(), req)
			requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
			after, found := peer.Task(task.ID)
			if !found || !reflect.DeepEqual(after, before) {
				t.Fatalf("rejected recovery changed the reservation: %+v", after)
			}
		})
	}
	t.Run("permissions_and_selected_database", func(t *testing.T) {
		store, _, recovery, req, _, run := newSQLIssueDispatchRecoveryFixture(t)
		if err := store.PutRun(run); err != nil {
			t.Fatal(err)
		}
		foreign := requireArchiveSQLStore(t, openSQLiteContractFixture(t))
		if _, ok := NewSQLIssueDispatchReservationRecovery(store.ProjectsRepo, store.IssuesRepo, foreign.RunsRepo); ok {
			t.Fatal("accepted a Run store from a different database")
		}
		owner := req.ActorID
		req.ActorID++
		_, err := recovery.RecoverIssueDispatchReservation(t.Context(), req)
		requireIssueDispatchRecoveryError(t, err, apperr.Forbidden)
		req.ActorID, req.IssueID = owner, "unknown-issue"
		_, err = recovery.RecoverIssueDispatchReservation(t.Context(), req)
		requireIssueDispatchRecoveryError(t, err, apperr.NotFound)
	})
}

func TestSQLIssueDispatchLinkDoesNotOverwriteOrRecreateReservation(t *testing.T) {
	store, peer, recovery, req, stale, original := newSQLIssueDispatchRecoveryFixture(t)
	if err := store.PutRun(original); err != nil {
		t.Fatal(err)
	}
	bound, err := recovery.RecoverIssueDispatchReservation(t.Context(), req)
	if err != nil || bound.Status != "completed" {
		t.Fatalf("initial recovery did not settle Task: %+v, %v", bound, err)
	}
	replica, ok := NewSQLIssueDispatchReservationRecovery(peer.ProjectsRepo, peer.IssuesRepo, peer.RunsRepo)
	if !ok {
		t.Fatal("peer linker unavailable")
	}
	linker := replica.(issuestore.DispatchReservationLinker)
	stale.RunID, stale.Status = original.ID, "running"
	got, err := linker.LinkIssueDispatchReservation(t.Context(), stale, req.ProjectID)
	if err != nil || !reflect.DeepEqual(got, bound) {
		t.Fatalf("late dispatch disturbed recovery: %+v, %v", got, err)
	}
	different := stale
	different.RunID = "different-run"
	_, err = linker.LinkIssueDispatchReservation(t.Context(), different, req.ProjectID)
	requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
	if err := store.DeleteRun(original.ID); err != nil {
		t.Fatal(err)
	}
	_, err = linker.LinkIssueDispatchReservation(t.Context(), stale, req.ProjectID)
	requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
	if err := store.DB.Delete(&taskRow{}, "id = ?", stale.ID).Error; err != nil {
		t.Fatal(err)
	}
	_, err = linker.LinkIssueDispatchReservation(t.Context(), stale, req.ProjectID)
	requireIssueDispatchRecoveryError(t, err, apperr.NotFound)
	if _, found := store.Task(stale.ID); found {
		t.Fatal("late dispatch recreated the deleted Task")
	}
}

func TestSQLIssueDispatchLinkKeepsProjectlessOrdinaryDispatch(t *testing.T) {
	store, _, recovery, req, _, run := newSQLIssueDispatchRecoveryFixture(t)
	const issueID, taskID = "old-projectless-issue", "old-projectless-task"
	if err := store.PutIssue(domain.Issue{ID: issueID, Title: "Projectless Issue"}); err != nil {
		t.Fatal(err)
	}
	task, created, err := store.ReserveIssueDispatchForProject(domain.Task{
		ID: taskID, IssueID: issueID, WorkflowID: run.WorkflowID, Status: "queued",
	}, "")
	if err != nil || !created {
		t.Fatalf("projectless dispatch reservation: %v", err)
	}
	run.ExecutionContext.IssueID, run.ExecutionContext.TaskID, run.ExecutionContext.ProjectID = issueID, taskID, ""
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	task.RunID, task.Status = run.ID, "running"
	linker := recovery.(issuestore.DispatchReservationLinker)
	_, err = linker.LinkIssueDispatchReservation(t.Context(), task, req.ProjectID)
	requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
	bound, err := linker.LinkIssueDispatchReservation(t.Context(), task, "")
	if err != nil || bound.RunID != run.ID || bound.Status != "completed" {
		t.Fatalf("projectless dispatch did not follow the durable Run: %+v, %v", bound, err)
	}
}

func newSQLIssueDispatchRecoveryFixture(t *testing.T) (*Store, *Store, issuestore.DispatchReservationRecovery, issuestore.DispatchReservationRecoveryRequest, domain.Task, domain.Run) {
	t.Helper()
	open := openSQLiteContractFixture(t)
	store, peer := requireArchiveSQLStore(t, open), requireArchiveSQLStore(t, open)
	recovery, ok := NewSQLIssueDispatchReservationRecovery(store.ProjectsRepo, store.IssuesRepo, store.RunsRepo)
	if !ok {
		t.Fatal("same-database recovery unavailable")
	}
	req := issuestore.DispatchReservationRecoveryRequest{ProjectID: "recovery-project", IssueID: "recovery-issue", TaskID: "recovery-task", ActorID: 102}
	if err := store.PutProject(domain.Project{ID: req.ProjectID, Name: "Recovery project", OwnerID: req.ActorID}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutIssue(domain.Issue{ID: req.IssueID, Title: "Recoverable dispatch", ProjectID: req.ProjectID, Status: "in_progress", LatestTaskID: req.TaskID}); err != nil {
		t.Fatal(err)
	}
	task, created, err := store.ReserveIssueDispatchForProject(domain.Task{
		ID: req.TaskID, IssueID: req.IssueID, WorkflowID: "recovery-workflow", Status: "queued", DispatchMode: "scheduled", ScheduleJobID: "recovery-schedule",
	}, req.ProjectID)
	if err != nil || !created {
		t.Fatalf("fixture reservation not persisted: %v", err)
	}
	run := domain.Run{ID: "recovery-original", WorkflowID: task.WorkflowID, Status: "succeeded", CreatedAt: time.Now().UTC(),
		Repository:       domain.RepositoryContext{RepositoryID: "recovery-repository", WorkBranch: "existing-work-branch"},
		ExecutionContext: domain.TelemetryContext{RunID: "recovery-original", TaskID: task.ID, IssueID: task.IssueID, ProjectID: req.ProjectID, WorkflowID: task.WorkflowID},
		Events:           []domain.RunEvent{{Type: "run.started", Message: "original Run history", Timestamp: time.Now().UTC()}},
	}
	return store, peer, recovery, req, task, run
}

func requireIssueDispatchRecoveryError(t *testing.T, err error, want apperr.Kind) {
	t.Helper()
	if found, ok := apperr.As(err); !ok || found.Kind != want {
		t.Fatalf("error = %v, want application error kind %v", err, want)
	}
}
