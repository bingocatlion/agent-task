// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/schedulestore"
)

func TestSQLProjectArchiveUsesDurableWorkBlockers(t *testing.T) {
	open := openSQLiteContractFixture(t)
	first := requireArchiveSQLStore(t, open)
	peer := requireArchiveSQLStore(t, open)
	archive := archiveCommandFor(t, first)
	if _, ok := NewSQLProjectArchive(first.ProjectsRepo, peer.RunsRepo, first.IssuesRepo, first.CatalogRepo); ok {
		t.Fatal("a different SQL handle was admitted to the archive transaction")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const projectID, foreignID, legacyIssueID = "archive-project", "archive-foreign", "archive-legacy-issue"
	const ownerID = 9231
	must(first.PutProject(domain.Project{ID: projectID, Name: "Archive project", OwnerID: ownerID}))
	must(first.PutProject(domain.Project{ID: foreignID, Name: "Foreign project", OwnerID: ownerID}))
	run := domain.Run{ID: "archive-legacy-run", Status: "waiting", ExecutionContext: domain.TelemetryContext{IssueID: legacyIssueID}}
	must(first.PutRun(run))
	must(first.PutIssue(domain.Issue{ID: legacyIssueID, Title: "Legacy Issue", ProjectID: projectID}))
	must(first.PutRun(domain.Run{ID: "archive-unrelated-run", Status: "waiting",
		ExecutionContext: domain.TelemetryContext{ProjectID: foreignID, IssueID: legacyIssueID}}))
	must(first.PutRun(domain.Run{ID: "archive-terminal-run", Status: "failed",
		ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}))
	task := domain.Task{ID: "archive-queued-task", IssueID: legacyIssueID, Status: "queued"}
	_, created, err := first.ReserveIssueDispatch(task)
	must(err)
	if !created {
		t.Fatal("missing pending Issue reservation")
	}
	enabled := domain.ScheduleJob{ID: "enabled-archive-schedule", ProjectID: projectID, Name: "Enabled schedule", Enabled: true, SkipDispatch: true}
	disabled := domain.ScheduleJob{ID: "disabled-archive-schedule", ProjectID: projectID, Name: "Disabled schedule", SkipDispatch: true}
	must(first.PutScheduleJob(enabled))
	must(first.PutScheduleJob(disabled))
	now := time.Now().UTC()
	claimed, err := first.ClaimScheduleJob(disabled.ID, "manual_run", now, nil)
	must(err)
	if err := peer.DeleteScheduleJobFor(claimed); !errors.Is(err, schedulestore.ErrAlreadyRunning) {
		t.Fatalf("scoped delete lost the active schedule occurrence: %v", err)
	}

	request := projectstore.ArchiveRequest{ProjectID: projectID, ActorID: ownerID, At: now}
	unprivileged := request
	unprivileged.ActorID++
	if _, err := archive.ArchiveProject(t.Context(), unprivileged); err == nil {
		t.Fatal("a caller who does not own the project archived it")
	} else if accessErr, ok := apperr.As(err); !ok || accessErr.Kind != apperr.Forbidden {
		t.Fatalf("unexpected archive permission error: %v", err)
	}
	result, err := archive.ArchiveProject(t.Context(), request)
	must(err)
	work := result.Work
	if !work.BlocksArchive() || work.UnfinishedRuns != 1 || work.IssueReservations != 1 ||
		work.RunningSchedules != 1 || !slices.Equal(work.EnabledScheduleNames, []string{enabled.Name}) || result.Project.ArchivedAt != nil {
		t.Fatalf("wrong archive blockers: %+v", result)
	}
	run.Status = "succeeded"
	must(first.PutRun(run))
	must(first.ReleaseTaskReservation(task.ID))
	_, err = first.SetScheduleJobEnabledFor(enabled, false)
	must(err)
	execution := domain.NewScheduleJobExecution(claimed, "manual_run")
	execution.Status, execution.FinishedAt = "success", &now
	claimed.LastStatus = "success"
	must(first.FinishScheduleJob(claimed, execution))
	result, err = archive.ArchiveProject(t.Context(), request)
	must(err)
	project, found := peer.Project(projectID)
	if result.Work.BlocksArchive() || !found || project.ArchivedAt == nil || project.ArchivedBy != ownerID {
		t.Fatalf("drained project did not archive: %+v / %+v", result, project)
	}
	if _, err := peer.SetScheduleJobEnabledFor(disabled, true); !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("enable after archive returned %v", err)
	}
	proposed := disabled
	proposed.Enabled = true
	if _, err := peer.SaveScheduleJobDefinition(proposed, disabled); !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("enabled definition save after archive returned %v", err)
	}
	if _, err := peer.ClaimScheduleJob(disabled.ID, "manual_run", now, nil); !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("manual claim after archive returned %v", err)
	}
}

func TestSQLProjectArchiveSerializesScheduleEnable(t *testing.T) {
	open := openSQLiteContractFixture(t)
	first := requireArchiveSQLStore(t, open)
	peer := requireArchiveSQLStore(t, open)
	archive := archiveCommandFor(t, first)
	const projectID = "archive-order-project"
	if err := first.PutProject(domain.Project{ID: projectID, Name: "Archive order project", OwnerID: 8}); err != nil {
		t.Fatal(err)
	}
	job := domain.ScheduleJob{ID: "archive-order-job", ProjectID: projectID, Name: "Schedule"}
	if err := first.PutScheduleJob(job); err != nil {
		t.Fatal(err)
	}
	type archiveDecision struct {
		result projectstore.ArchiveResult
		err    error
	}
	start := make(chan struct{})
	archived := make(chan archiveDecision, 1)
	enabled := make(chan error, 1)
	go func() {
		<-start
		result, err := archive.ArchiveProject(t.Context(), projectstore.ArchiveRequest{ProjectID: projectID, ActorID: 8, At: time.Now()})
		archived <- archiveDecision{result, err}
	}()
	go func() {
		<-start
		_, err := peer.SetScheduleJobEnabledFor(job, true)
		enabled <- err
	}()
	close(start)
	archiveReply, enableErr := <-archived, <-enabled
	if archiveReply.err != nil {
		t.Fatal(archiveReply.err)
	}
	storedProject, projectFound := peer.Project(projectID)
	storedJob, jobFound := first.ScheduleJob(job.ID)
	switch {
	case enableErr == nil:
		if !archiveReply.result.Work.BlocksArchive() || storedProject.ArchivedAt != nil || !storedJob.Enabled {
			t.Fatalf("an enabled schedule did not prevent archiving: %+v", archiveReply.result)
		}
	case errors.Is(enableErr, projectstore.ErrProjectArchived):
		if archiveReply.result.Work.BlocksArchive() || storedProject.ArchivedAt == nil || storedJob.Enabled {
			t.Fatalf("archiving did not prevent the schedule enable: %+v", archiveReply.result)
		}
	default:
		t.Fatal(enableErr)
	}
	if !projectFound || !jobFound {
		t.Fatal("the serialized operations lost the project or schedule")
	}
}

func requireArchiveSQLStore(t *testing.T, open func() (*Store, error)) *Store {
	t.Helper()
	store, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

func archiveCommandFor(t *testing.T, store *Store) projectstore.ArchiveCommand {
	t.Helper()
	archive, ok := NewSQLProjectArchive(store.ProjectsRepo, store.RunsRepo, store.IssuesRepo, store.CatalogRepo)
	if !ok {
		t.Fatal("the selected execution database did not compose an archive command")
	}
	return archive
}
