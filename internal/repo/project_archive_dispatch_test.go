// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectstore"
	"agentflow/internal/runstore"
)

func TestSQLProjectArchiveSerializesRunAndIssueReservation(t *testing.T) {
	for _, kind := range []string{"keyed_run", "ordinary_run", "issue_reservation"} {
		t.Run(kind, func(t *testing.T) {
			open := openSQLiteContractFixture(t)
			first := requireArchiveSQLStore(t, open)
			peer := requireArchiveSQLStore(t, open)
			archive := archiveCommandFor(t, first)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			const projectID, issueID, taskID, runID = "archive-order-project", "archive-order-issue", "archive-order-task", "archive-order-run"
			must(first.PutProject(domain.Project{ID: projectID, Name: "Archive order project", OwnerID: 8}))
			must(first.PutIssue(domain.Issue{ID: issueID, Title: "Archive order issue", ProjectID: projectID}))
			run := domain.Run{ID: runID, Status: "waiting", ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}
			task := domain.Task{ID: taskID, IssueID: issueID, WorkflowID: "original-workflow", Status: "queued"}
			dispatch := runstore.Dispatch{ProjectID: projectID, DispatchKey: "original-dispatch-key", Fingerprint: "original-dispatch-fingerprint"}
			req := projectstore.ArchiveRequest{ProjectID: projectID, ActorID: 8, At: time.Now()}
			type decision struct {
				result projectstore.ArchiveResult
				err    error
			}
			start := make(chan struct{})
			archived := make(chan decision, 1)
			writer := make(chan error, 1)
			go func() {
				<-start
				result, err := archive.ArchiveProject(t.Context(), req)
				archived <- decision{result, err}
			}()
			go func() {
				<-start
				switch kind {
				case "keyed_run":
					_, _, err := peer.CreateDispatchedRun(run, dispatch)
					writer <- err
				case "ordinary_run":
					writer <- peer.PutRun(run)
				case "issue_reservation":
					_, _, err := peer.ReserveIssueDispatchForProject(task, projectID)
					writer <- err
				}
			}()
			close(start)
			archiveReply, writeErr := <-archived, <-writer
			must(archiveReply.err)
			project, found := peer.Project(projectID)
			if !found {
				t.Fatal("the archive race lost the project")
			}
			if writeErr == nil {
				if project.ArchivedAt != nil || !archiveReply.result.Work.BlocksArchive() {
					t.Fatalf("the project archived after accepting %s", kind)
				}
				if kind == "issue_reservation" {
					if archiveReply.result.Work.IssueReservations != 1 {
						t.Fatal("the accepted Issue first-run reservation did not block archiving")
					}
					run.ExecutionContext.IssueID, run.ExecutionContext.TaskID = issueID, taskID
					must(peer.PutRun(run))
					task.RunID, task.Status = runID, "running"
					must(peer.PutTask(task))
					result, err := archive.ArchiveProject(t.Context(), req)
					must(err)
					if result.Work.IssueReservations != 0 || result.Work.UnfinishedRuns != 1 {
						t.Fatalf("linking the original Task lost the blocker: %+v", result.Work)
					}
				} else if persisted, found := first.Run(run.ID); !found || persisted.Status != "waiting" {
					t.Fatal("accepted work was not durable on the other connection")
				}
				return
			}
			if !errors.Is(writeErr, projectstore.ErrProjectArchived) || project.ArchivedAt == nil {
				t.Fatalf("work rejected without an archived project: %v", writeErr)
			}
			switch kind {
			case "keyed_run":
				if _, err := first.RunForDispatch(projectID, dispatch.DispatchKey, dispatch.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
					t.Fatalf("a rejected dispatch consumed its key: %v", err)
				}
			case "issue_reservation":
				if first.IssueHasTaskForWorkflow(issueID, task.WorkflowID) {
					t.Fatal("a rejected Issue dispatch consumed the first-run slot")
				}
			}
			if _, found := first.Run(run.ID); found {
				t.Fatal("a rejected dispatch persisted a Run")
			}
			must(first.SetProjectArchived(projectID, nil, 0))
			switch kind {
			case "keyed_run":
				stored, created, err := peer.CreateDispatchedRun(run, dispatch)
				if err != nil || !created || stored.ID != runID {
					t.Fatalf("same dispatch key did not work after restore: %+v, %v", stored, err)
				}
			case "issue_reservation":
				stored, created, err := peer.ReserveIssueDispatchForProject(task, projectID)
				if err != nil || !created || stored.ID != taskID {
					t.Fatalf("same first-run reservation did not work after restore: %+v, %v", stored, err)
				}
			}
		})
	}
}

func TestSQLArchiveWorkFenceKeepsExistingRunLifecycle(t *testing.T) {
	open := openSQLiteContractFixture(t)
	store := requireArchiveSQLStore(t, open)
	const projectID, legacyIssueID = "archive-history-project", "archive-projectless-issue"
	if err := store.PutProject(domain.Project{ID: projectID, Name: "Archive history project", OwnerID: 9}); err != nil {
		t.Fatal(err)
	}
	run := domain.Run{ID: "archive-existing-run", Status: "waiting", ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	// Reproduce historical data that predates guarded project archiving.
	if err := store.SetProjectArchived(projectID, &at, 9); err != nil {
		t.Fatal(err)
	}
	run.Status = "running"
	if err := store.PutRun(run); err != nil {
		t.Fatalf("an existing waiting Run could not advance: %v", err)
	}
	run.Status = "succeeded"
	if err := store.PutRun(run); err != nil {
		t.Fatalf("an existing Run could not settle: %v", err)
	}
	run.Status = "waiting"
	if err := store.PutRun(run); !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("a new attempt on an archived project returned %v", err)
	}
	if err := store.PutIssue(domain.Issue{ID: legacyIssueID, Title: "Legacy projectless Issue"}); err != nil {
		t.Fatal(err)
	}
	legacy := domain.Task{ID: "projectless-first-run-task", IssueID: legacyIssueID, Status: "queued"}
	if _, _, err := store.ReserveIssueDispatchForProject(legacy, projectID); !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("a stale archived scope returned %v", err)
	}
	if _, _, err := store.ReserveIssueDispatchForProject(legacy, "wrong-live-scope"); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("a stale Issue scope returned %v", err)
	}
	if _, created, err := store.ReserveIssueDispatch(legacy); err != nil || !created {
		t.Fatalf("the historical projectless Issue could not reserve a first run: %v", err)
	}
}
