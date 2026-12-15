// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectstore"
)

func TestSQLIssueDispatchAbandonLedger(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres", "mysql"} {
		t.Run(backend, func(t *testing.T) {
			var open func() (*Store, error)
			switch backend {
			case "postgres":
				open = openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_ISSUE_DISPATCH_DSN")
			case "mysql":
				dsn := mySQLContractFixtureDSN(t, "MANTIS_EXECUTION_TEST_MYSQL_ISSUE_DISPATCH_DSN")
				open = func() (*Store, error) { return OpenMySQLExecution(t.Context(), dsn) }
			default:
				open = openSQLiteContractFixture(t)
			}
			store, peer := requireArchiveSQLStore(t, open), requireArchiveSQLStore(t, open)
			if backend == "mysql" {
				var used bool
				err := store.DB.Raw(`SELECT EXISTS (SELECT 1 FROM projects) OR EXISTS (SELECT 1 FROM issues)
					OR EXISTS (SELECT 1 FROM tasks) OR EXISTS (SELECT 1 FROM runs)
					OR EXISTS (SELECT 1 FROM issue_dispatch_attempts)`).Scan(&used).Error
				if err != nil || used {
					t.Fatalf("MySQL abandonment fixture must have a fresh audited catalog: %v", err)
				}
			}
			recovery, ok := NewSQLIssueDispatchReservationRecovery(peer.ProjectsRepo, peer.IssuesRepo, peer.RunsRepo)
			if !ok {
				t.Fatal("recovery command unavailable")
			}
			abandon := recovery.(issuestore.DispatchReservationAbandoner).AbandonIssueDispatchReservation
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			req := issuestore.DispatchReservationAbandonRequest{
				DispatchReservationRecoveryRequest: issuestore.DispatchReservationRecoveryRequest{
					ProjectID: "abandon-project", IssueID: "abandon-issue", TaskID: "abandon-primary", ActorID: 113,
				},
				Reason: "The previous process stopped before submitting the Run",
			}
			if backend == "mysql" {
				// Exercise free-text receipts on a MySQL database whose default
				// charset can differ from that of the ledger table.
				req.Reason += " 🧪"
			}
			must(store.PutProject(domain.Project{ID: req.ProjectID, Name: "Abandonment", OwnerID: req.ActorID}))
			must(store.PutIssue(domain.Issue{ID: req.IssueID, Title: "Interrupted dispatch", ProjectID: req.ProjectID, Status: "in_progress", LatestTaskID: req.TaskID}))
			original := domain.Task{ID: req.TaskID, IssueID: req.IssueID, WorkflowID: "abandon-workflow", Status: "queued", DispatchMode: "primary"}
			legacy, created, err := store.ReserveIssueDispatchForProject(original, req.ProjectID)
			must(err)
			if !created {
				t.Fatal("fixture did not reserve legacy Task")
			}
			_, err = abandon(t.Context(), req)
			requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
			req.LegacyWritersDrained = true
			forbidden := req
			forbidden.ActorID++
			_, err = abandon(t.Context(), forbidden)
			requireIssueDispatchRecoveryError(t, err, apperr.Forbidden)
			child := domain.Run{ID: "abandon-orphan-child", WorkflowID: original.WorkflowID, Status: "succeeded", ExecutionContext: domain.TelemetryContext{
				ProjectID: req.ProjectID, IssueID: req.IssueID, TaskID: req.TaskID, ParentRunID: "deleted-root",
			}}
			must(store.PutRun(child))
			_, err = abandon(t.Context(), req)
			requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
			must(store.DeleteRun(child.ID))

			archive := archiveCommandFor(t, store)
			archiveReq := projectstore.ArchiveRequest{ProjectID: req.ProjectID, ActorID: req.ActorID, At: time.Now()}
			before, err := archive.ArchiveProject(t.Context(), archiveReq)
			must(err)
			if before.Project.ArchivedAt != nil || before.Work.IssueReservations != 1 {
				t.Fatalf("legacy reservation did not block archiving: %+v", before)
			}
			receipt, err := abandon(t.Context(), req)
			must(err)
			retired, found := store.Task(req.TaskID)
			issue, issueFound := store.Issue(req.IssueID)
			if !found || !issueFound || !issuestore.IsAbandonedDispatch(retired) || issue.LatestTaskID != "" || issue.Status != "todo" ||
				store.IssueHasTask(req.IssueID) || store.IssueHasTaskForWorkflow(req.IssueID, original.WorkflowID) {
				t.Fatalf("abandonment left first dispatch consumed: task=%+v issue=%+v", retired, issue)
			}
			archived, err := archive.ArchiveProject(t.Context(), archiveReq)
			must(err)
			if archived.Project.ArchivedAt == nil {
				t.Fatal("abandoned reservation still blocks archival")
			}
			_, _, err = peer.ReserveIssueDispatchAttempt(t.Context(), original, req.ProjectID)
			if !errors.Is(err, projectstore.ErrProjectArchived) {
				t.Fatalf("archived project accepted a new attempt: %v", err)
			}
			must(store.SetProjectArchived(req.ProjectID, nil, 0))
			first, created, err := peer.ReserveIssueDispatchAttempt(t.Context(), original, req.ProjectID)
			must(err)
			if !created || first.ID != legacy.ID || first.DispatchGeneration != 1 || first.DispatchReservedAt == nil || !first.CreatedAt.Equal(legacy.CreatedAt) {
				t.Fatalf("invalid reclaim of legacy first-dispatch identity: %+v", first)
			}
			again, err := abandon(t.Context(), req)
			if err != nil || !reflect.DeepEqual(again, receipt) {
				t.Fatalf("old receipt did not replay after reclaim: %+v %v", again, err)
			}
			stale := req
			stale.Reason = "different reason"
			_, err = abandon(t.Context(), stale)
			requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
			obsolete := domain.Run{ID: "abandon-delayed-legacy-run", WorkflowID: original.WorkflowID, Status: "waiting",
				ExecutionContext: domain.TelemetryContext{ProjectID: req.ProjectID, IssueID: req.IssueID, TaskID: req.TaskID}}
			err = store.PutRun(obsolete)
			requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
			if _, found := peer.Run(obsolete.ID); found {
				t.Fatal("a stale generation-zero Run reached durable storage")
			}
			err = store.PutTask(legacy)
			requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
			must(store.ReleaseTaskReservation(first.ID))
			must(store.UpdateTaskStatus(legacy, "failed"))
			current, found := store.Task(first.ID)
			if !found || current.DispatchGeneration != first.DispatchGeneration || current.Status != "queued" || !store.IssueHasTask(req.IssueID) {
				t.Fatal("a legacy release or status update changed the current generation")
			}

			must(peer.RecordIssueDispatchFailure(t.Context(), first, req.ProjectID, true))
			second, created, err := store.ReserveIssueDispatchAttempt(t.Context(), original, req.ProjectID)
			must(err)
			if !created || second.DispatchGeneration != 2 || second.ID != legacy.ID {
				t.Fatalf("workspace rejection did not release its generation: %+v", second)
			}
			err = peer.RecordIssueDispatchFailure(t.Context(), first, req.ProjectID, false)
			requireIssueDispatchRecoveryError(t, err, apperr.Conflict)
			next := req
			next.ExpectedGeneration, next.LegacyWritersDrained = second.DispatchGeneration, false
			receipt2, err := abandon(t.Context(), next)
			must(err)
			if receipt2.Generation != 2 || receipt2.ActorID != next.ActorID {
				t.Fatalf("managed abandonment lost its distinct receipt: %+v", receipt2)
			}
			var attempts []issueDispatchAttemptRow
			must(store.DB.Where("task_id = ?", req.TaskID).Order("generation ASC").Find(&attempts).Error)
			if len(attempts) != 3 || attempts[0].State != dispatchAbandoned || attempts[1].State != dispatchReleased || attempts[2].State != dispatchAbandoned {
				t.Fatalf("attempt history changed across reclaim: %+v", attempts)
			}
		})
	}
}
