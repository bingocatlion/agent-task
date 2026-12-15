// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"strings"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

func TestSQLIssueDispatchStartBindsWithRunAdmission(t *testing.T) {
	for _, mode := range []string{"ordinary", "auto_candidate", "auto_queue"} {
		t.Run(mode, func(t *testing.T) {
			store, peer, reservation, run := newRunIssueDispatchFixture(t)
			submit := store.PutRun
			wantStatus := "running"
			switch mode {
			case "auto_candidate":
				runner := domain.Runner{ID: "dispatch-runner", OwnerUserID: 7, Status: domain.RunnerStatusOnline,
					RunnerVersion: domain.RunnerVersionDefaultSelection}
				if err := store.PutRunner(runner); err != nil {
					t.Fatal(err)
				}
				if err := store.SetRunnerSharedProjects(runner.ID, runner.OwnerUserID, []string{run.ExecutionContext.ProjectID}); err != nil {
					t.Fatal(err)
				}
				run.ExecutionContext.ResponsibleUserID = runner.OwnerUserID
				run.ExecutionContext.ExecutionPool = domain.ExecutionPoolProjectAuto
				key := runnerAdmissionBucketKey(runner.ID)
				plan, _ := autoAdmissionPlan(run, key, &runner)
				run.ExecutionContext = plan.ExecutionContext
				submit = func(run domain.Run) error {
					admitted, err := store.TryAdmitRunOnCandidate(run, key)
					if err == nil && !admitted {
						t.Fatal("available Runner did not admit the reservation")
					}
					return err
				}
			case "auto_queue":
				wantStatus = "queued"
				run.ExecutionContext.ExecutionPool = domain.ExecutionPoolProjectAuto
				submit = store.EnqueueProjectAutoRun
			}

			for _, generation := range []int64{0, reservation.DispatchGeneration + 1} {
				stale := run
				stale.IssueDispatchGeneration = generation
				requireIssueDispatchRecoveryError(t, submit(stale), apperr.Conflict)
				if _, exists := peer.RunState(run.ID); exists {
					t.Fatal("a stale attempt exposed Run state")
				}
			}
			assertRunIssueDispatchAttempt(t, peer, reservation, dispatchReserved, "")
			if err := submit(run); err != nil {
				t.Fatal(err)
			}
			stored, exists := peer.RunState(run.ID)
			if !exists || stored.Status != wantStatus || stored.IssueDispatchGeneration != 0 {
				t.Fatalf("independent Run read = %+v", stored)
			}
			assertRunIssueDispatchAttempt(t, peer, reservation, dispatchStarted, run.ID)
			task, _ := peer.Task(reservation.ID)
			if task.Status != wantStatus || task.Repository.WorkBranch != "reserved-branch" {
				t.Fatalf("Task does not reflect admitted Run: %+v", task)
			}
			issue, found := peer.Issue(reservation.IssueID)
			if !found || issue.LatestTaskID != reservation.ID || issue.Status != "in_progress" {
				t.Fatalf("Issue was not updated with the Run and Task: %+v", issue)
			}

			// Generationless updates and children of the committed Run still
			// work. Only a new top-level write can consume a reservation.
			stored.Status = "succeeded"
			if err := peer.PutRun(stored); err != nil {
				t.Fatal(err)
			}
			child := stored
			child.ID, child.ExecutionContext.RunID, child.ExecutionContext.ParentRunID = "dispatch-child", "dispatch-child", run.ID
			child.Events = nil
			if err := peer.PutRun(child); err != nil {
				t.Fatal(err)
			}
			assertRunIssueDispatchAttempt(t, store, reservation, dispatchStarted, run.ID)
		})
	}
}

func TestSQLIssueDispatchStartRollsBackLinkAndLedgerOnRunEventFailure(t *testing.T) {
	store, peer, reservation, run := newRunIssueDispatchFixture(t)
	if err := store.DB.Exec(`CREATE TRIGGER fail_issue_dispatch_event BEFORE INSERT ON run_events
		WHEN NEW.run_id = 'managed-issue-run' BEGIN SELECT RAISE(ABORT, 'reject dispatch event'); END`).Error; err != nil {
		t.Fatal(err)
	}
	if err := store.PutRun(run); err == nil || !strings.Contains(err.Error(), "reject dispatch event") {
		t.Fatalf("Run write did not propagate the injected event failure: %v", err)
	}
	if _, exists := peer.RunState(run.ID); exists {
		t.Fatal("rolled-back Run was visible to a second connection")
	}
	assertRunIssueDispatchAttempt(t, peer, reservation, dispatchReserved, "")
	if issue, _ := peer.Issue(reservation.IssueID); issue.LatestTaskID != "" || issue.Status != "todo" {
		t.Fatalf("rolled-back issue was modified: %+v", issue)
	}
	if err := store.DB.Exec("DROP TRIGGER fail_issue_dispatch_event").Error; err != nil {
		t.Fatal(err)
	}
	if err := peer.PutRun(run); err != nil {
		t.Fatalf("exact reservation was not retryable after rollback: %v", err)
	}
	assertRunIssueDispatchAttempt(t, store, reservation, dispatchStarted, run.ID)
}

func TestSQLIssueDispatchStartRejectsReclaimedGeneration(t *testing.T) {
	store, peer, reservation, run := newRunIssueDispatchFixture(t)
	if err := store.RecordIssueDispatchFailure(t.Context(), reservation, run.ExecutionContext.ProjectID, true); err != nil {
		t.Fatal(err)
	}
	next, created, err := peer.ReserveIssueDispatchAttempt(t.Context(), domain.Task{
		ID: reservation.ID, IssueID: reservation.IssueID, WorkflowID: reservation.WorkflowID, Status: "queued",
	}, run.ExecutionContext.ProjectID)
	if err != nil || !created || next.DispatchGeneration != reservation.DispatchGeneration+1 {
		t.Fatalf("retry did not claim the next reservation generation: %+v %v", next, err)
	}
	requireIssueDispatchRecoveryError(t, store.PutRun(run), apperr.Conflict)
	legacy := run
	legacy.IssueDispatchGeneration = 0
	requireIssueDispatchRecoveryError(t, store.PutRun(legacy), apperr.Conflict)
	if _, exists := peer.RunState(run.ID); exists {
		t.Fatal("rejected generations created a Run")
	}
	assertRunIssueDispatchAttempt(t, store, next, dispatchReserved, "")
	run.IssueDispatchGeneration = next.DispatchGeneration
	if err := peer.PutRun(run); err != nil {
		t.Fatal(err)
	}
	assertRunIssueDispatchAttempt(t, store, next, dispatchStarted, run.ID)
}

func newRunIssueDispatchFixture(t *testing.T) (*Store, *Store, domain.Task, domain.Run) {
	t.Helper()
	open := openSQLiteContractFixture(t)
	store, peer := requireArchiveSQLStore(t, open), requireArchiveSQLStore(t, open)
	const projectID, issueID, taskID, workflowID = "managed-issue-project", "managed-issue", "managed-issue-task", "managed-loop"
	if err := store.PutProject(domain.Project{ID: projectID, Name: "Managed", OwnerID: 7}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: "Managed issue", Status: "todo"}); err != nil {
		t.Fatal(err)
	}
	task, created, err := store.ReserveIssueDispatchAttempt(t.Context(), domain.Task{
		ID: taskID, IssueID: issueID, WorkflowID: workflowID, Status: "queued", DispatchMode: "primary",
	}, projectID)
	if err != nil || !created || task.DispatchGeneration <= 0 {
		t.Fatalf("managed dispatch was not reserved: %+v %v", task, err)
	}
	run := admissionRun("managed-issue-run", projectID)
	run.WorkflowID, run.IssueDispatchGeneration = workflowID, task.DispatchGeneration
	run.ExecutionContext.IssueID, run.ExecutionContext.TaskID = issueID, taskID
	run.Events = []domain.RunEvent{{Type: "run.started", Message: "Original execution"}}
	run.Repository = domain.RepositoryContext{RepositoryID: "repo", WorkBranch: "reserved-branch"}
	return store, peer, task, run
}

func assertRunIssueDispatchAttempt(t *testing.T, store *Store, reservation domain.Task, state, runID string) {
	t.Helper()
	attempt, found, err := latestIssueDispatchAttempt(store.DB, reservation.ID)
	if err != nil || !found || attempt.Generation != reservation.DispatchGeneration || attempt.State != state || attempt.RunID != runID {
		t.Fatalf("dispatch ledger differs from the committed Run: %+v %v", attempt, err)
	}
	task, found := store.Task(reservation.ID)
	if !found || task.DispatchGeneration != reservation.DispatchGeneration || task.RunID != runID ||
		task.DispatchMode != reservation.DispatchMode {
		t.Fatalf("Task differs from the dispatch ledger: %+v", task)
	}
}
