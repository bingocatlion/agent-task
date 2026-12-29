// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
)

func TestIssueDispatchUsesSelectedExecutionStores(t *testing.T) {
	testIssueDispatchSelectedStore(t, cvAStore(t))
}

func TestIssueDispatchUsesSelectedMySQL(t *testing.T) {
	testIssueDispatchSelectedStore(t, openSelectedMySQLFixture(t))
}

func TestIssueDispatchUsesSelectedPostgres(t *testing.T) {
	testIssueDispatchSelectedStore(t, openSelectedPostgresFixture(t))
}

func testIssueDispatchSelectedStore(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-issue-dispatch-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	control := cvAStore(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const (
		projectID = "selected-dispatch-project"
		workflow  = "selected-dispatch-loop"
		sandbox   = "selected-dispatch-native"
		firstID   = "selected-dispatch-trigger"
		secondID  = "selected-dispatch-owner"
		legacyID  = "selected-dispatch-legacy"
		retryID   = "selected-dispatch-retry"
	)
	owner := domain.User{ID: 90136, LoginName: "selected-dispatch-owner"}
	operator := domain.User{ID: 90137, LoginName: "selected-dispatch-operator"}
	stepOwner := domain.User{ID: 90138, LoginName: "selected-dispatch-step-owner"}
	project := domain.Project{ID: projectID, Name: "Selected dispatch", OwnerID: owner.ID, Members: []domain.ProjectMember{
		{UserID: operator.ID, Role: domain.ProjectRoleMaintainer},
		{UserID: stepOwner.ID, Role: domain.ProjectRoleMaintainer},
	}}
	must(control.PutUser(owner))
	must(control.PutProject(project))
	for _, user := range []domain.User{owner, operator, stepOwner} {
		must(selected.PutUser(user))
	}
	must(selected.PutProject(project))
	must(selected.PutSandbox(domain.SandboxProfile{ID: sandbox, Name: "Selected test sandbox", ProjectID: projectID, Driver: "native"}))
	must(selected.PutWorkflow(domain.WorkflowDefinition{ID: workflow, Name: "Selected LOOP", ProjectID: projectID, SandboxProfileID: sandbox,
		Nodes: []domain.WorkflowNode{{ID: "approval", Name: "Approval", Type: "approval", MaxAttempts: 1}}}))
	first := domain.Issue{ID: firstID, Title: "Selected trigger issue", ProjectID: projectID, WorkflowID: workflow,
		AssigneeUserID: owner.ID, Status: "todo"}
	must(selected.PutIssue(first))
	controlIssue := first
	controlIssue.Title = "Control issue"
	must(control.PutIssue(controlIssue))
	firstTaskID := primaryTaskID(firstID, workflow)
	must(control.PutTask(domain.Task{ID: firstTaskID, IssueID: firstID, WorkflowID: workflow, Status: "failed"}))
	second := first
	second.ID, second.Title = secondID, "Selected step owner issue"
	second.SOPBindings = []domain.IssueSOPBinding{{WorkflowID: workflow, AssigneeUserID: stepOwner.ID}}
	must(selected.PutIssue(second))
	legacy := first
	legacy.ID, legacy.Title = legacyID, "Selected interrupted dispatch"
	must(selected.PutIssue(legacy))
	retried := first
	retried.ID, retried.Title = retryID, "Selected dispatch retry"
	must(selected.PutIssue(retried))

	storage := ExecutionHTTPStorage{Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo, Runs: selected.RunsRepo,
		Assets: selected.CatalogRepo, Workflows: selected.CatalogRepo, Repositories: selected.CatalogRepo, Schedules: selected.CatalogRepo}
	newRouter := func(admission runstore.Admission) (http.Handler, *engine.Engine, *Background) {
		t.Helper()
		e := engine.NewWithExecutionRuntime(control, runtime.NewManager(t.TempDir()), selected.CatalogRepo, selected.CatalogRepo,
			engine.ExecutionConfiguration{Accounts: selected.UsersRepo, Issues: selected.IssuesRepo, Projects: selected.ProjectsRepo},
			engine.ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: admission, Artifacts: selected.RunsRepo, Timeline: selected.RunsRepo})
		e.ConfigureExecution("selected-dispatch-http", "fixture-host", time.Minute, false)
		handler, bg := NewWithNotificationsAndBackground(t.Context(), control, e, nil, "", "", notification.New(control), BackgroundOptions{ExecutionStorage: storage})
		t.Cleanup(bg.Stop)
		return handler, e, bg
	}
	mixed, _, _ := newRouter(control.RunsRepo)
	route := "/api/issues/" + firstID + "/dispatch"
	requestJSONAuthed[map[string]any](t, mixed, operator, http.MethodPost, route, nil, http.StatusServiceUnavailable)
	before, _ := selected.Issue(firstID)
	if selected.IssueHasTask(firstID) || before.LatestTaskID != "" || before.Status != "todo" {
		t.Fatalf("mixed admission changed the selected issue: %+v", before)
	}
	handler, execution, _ := newRouter(selected.RunsRepo)
	for _, tc := range []struct {
		id      string
		account int64
	}{
		{firstID, operator.ID},
		{secondID, stepOwner.ID},
	} {
		task := requestJSONAuthed[domain.Task](t, handler, operator, http.MethodPost, "/api/issues/"+tc.id+"/dispatch", nil, http.StatusCreated)
		run, runFound := selected.Run(task.RunID)
		saved, taskFound := selected.Task(task.ID)
		issue, _ := selected.Issue(tc.id)
		if !runFound || !taskFound || task.DispatchGeneration <= 0 || task.ID != primaryTaskID(tc.id, workflow) ||
			saved.RunID != run.ID || run.ExecutionContext.TaskID != task.ID || run.ExecutionContext.ResponsibleUserID != tc.account ||
			issue.LatestTaskID != task.ID || issue.Status != "in_progress" {
			t.Fatalf("dispatch for %s used a different authority: task=%+v run user=%d issue=%+v", tc.id, task, run.ExecutionContext.ResponsibleUserID, issue)
		}
		if _, found := control.Run(task.RunID); found {
			t.Fatal("dispatch created a run in the control database")
		}
	}
	requestJSONAuthed[map[string]any](t, handler, operator, http.MethodPost, route, nil, http.StatusConflict)
	shadow, _ := control.Task(firstTaskID)
	controlIssue, _ = control.Issue(firstID)
	if shadow.RunID != "" || shadow.Status != "failed" || controlIssue.LatestTaskID != "" {
		t.Fatalf("dispatch touched the control records: task=%+v issue=%+v", shadow, controlIssue)
	}

	reservation, created, err := selected.ReserveIssueDispatchForProject(domain.Task{ID: primaryTaskID(legacyID, workflow),
		IssueID: legacyID, WorkflowID: workflow, Status: "queued", DispatchMode: "primary"}, projectID)
	if err != nil || !created {
		t.Fatalf("reserve original dispatch: %+v %v", reservation, err)
	}
	original := domain.Run{ID: "selected-dispatch-original-run", WorkflowID: workflow, Status: "succeeded",
		ExecutionContext: domain.TelemetryContext{ProjectID: projectID, IssueID: legacyID, TaskID: reservation.ID}}
	must(selected.PutRun(original))
	path := issueDispatchRecoveryPath(reservation)
	requestJSONAuthed[map[string]any](t, handler, operator, http.MethodPost, path, nil, http.StatusForbidden)
	for range 2 {
		recovered := requestJSONAuthed[domain.Task](t, handler, owner, http.MethodPost, path, nil, http.StatusOK)
		if recovered.ID != reservation.ID || recovered.RunID != original.ID || recovered.Status != "completed" {
			t.Fatalf("recovery did not return the original selected task and run: %+v", recovered)
		}
	}
	if _, found := control.Task(reservation.ID); found {
		t.Fatal("recovery wrote the task into the control database")
	}

	d := &deps{repo: control, engine: execution}
	storage.configure(d)
	d.issueDispatchRecovery = selectedSQLIssueDispatchReservationRecovery(d)
	previousProject := "previous-project"
	if _, err := dispatchIssue(d, dispatchRequest{IssueID: retryID, ExpectedProjectID: &previousProject}); cvBHTTPStatusRound2(err) != http.StatusConflict ||
		selected.IssueHasTask(retryID) {
		t.Fatalf("dispatch did not reject the moved issue before reservation: %v", err)
	}
	if _, err := dispatchIssue(d, dispatchRequest{IssueID: retryID, WorkspaceRunID: "missing-conversation-workspace"}); err == nil {
		t.Fatal("dispatch accepted a missing conversation workspace")
	}
	retryTaskID := primaryTaskID(retryID, workflow)
	failed, found := selected.Task(retryTaskID)
	if !found || failed.Status != "abandoned" || failed.RunID != "" || failed.DispatchGeneration <= 0 {
		t.Fatalf("failed start left the selected reservation active: %+v", failed)
	}
	retriedTask := requestJSONAuthed[domain.Task](t, handler, operator, http.MethodPost, "/api/issues/"+retryID+"/dispatch", nil, http.StatusCreated)
	if retriedTask.ID != retryTaskID || retriedTask.RunID == "" || retriedTask.DispatchGeneration <= failed.DispatchGeneration {
		t.Fatalf("retry did not consume a fresh generation of the selected task: %+v", retriedTask)
	}
	if _, found := control.Task(retryTaskID); found {
		t.Fatal("failed start or retry wrote the task into the control database")
	}

	t.Run("selected_schedule_candidates", func(t *testing.T) {
		t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "true")
		const jobID = "selected-dispatch-scheduled-job"
		scheduled := first
		scheduled.ID, scheduled.Title, scheduled.Source = "selected-dispatch-scheduled", "Scheduled issue", "tapd"
		handled := scheduled
		handled.ID, handled.Title = "selected-dispatch-previously-run", "Already handled issue"
		primaryOnly := scheduled
		primaryOnly.ID, primaryOnly.Title = "primary-only-scheduled-issue", "Control database only"
		must(selected.PutIssue(scheduled))
		must(selected.PutIssue(handled))
		must(control.PutIssue(scheduled))
		must(control.PutIssue(primaryOnly))
		must(control.PutTask(domain.Task{ID: primaryTaskID(scheduled.ID, workflow), IssueID: scheduled.ID, WorkflowID: workflow, Status: "failed"}))
		must(selected.PutTask(domain.Task{ID: primaryTaskID(handled.ID, workflow), IssueID: handled.ID, WorkflowID: workflow, Status: "completed"}))
		must(selected.PutScheduleJob(domain.ScheduleJob{ID: jobID, ProjectID: projectID, Name: "Selected schedule",
			WorkflowID: workflow, IssueStatuses: []string{"todo"}, Source: "tapd"}))

		_, _, scheduledBG := newRouter(selected.RunsRepo)
		if scheduledBG.scheduler == nil {
			t.Fatal("the normal server did not wire the scheduler")
		}
		result, err := scheduledBG.scheduler.RunNow(jobID)
		if err != nil || result.LastStatus != "success" || result.LastPulled != 2 || result.LastDispatched != 1 {
			t.Fatalf("scheduled dispatch did not use the selected match and task history: %+v %v", result, err)
		}
		task, ok := selected.Task(primaryTaskID(scheduled.ID, workflow))
		if !ok || task.RunID == "" {
			t.Fatalf("eligible selected issue has no run: %+v", task)
		}
		run, ok := selected.Run(task.RunID)
		if !ok || run.ExecutionContext.ScheduleJobID != jobID || run.ExecutionContext.IssueID != scheduled.ID {
			t.Fatalf("selected run does not identify the original schedule and issue: %+v", run.ExecutionContext)
		}
		if _, exists := control.Run(task.RunID); exists || control.IssueHasTask(primaryOnly.ID) {
			t.Fatal("selected schedule ran a control-database issue or wrote into the control database")
		}
	})

	t.Run("selected_baseline_catalog_and_runs", func(t *testing.T) {
		const repoID, extraID, controlOnly = "selected-align-repo", "selected-align-extra", "primary-align-repo"
		for _, id := range []string{repoID, extraID} {
			must(selected.PutRepository(domain.Repository{ID: id, ProjectID: projectID, Name: id, DefaultBranch: "main"}))
		}
		must(control.PutRepository(domain.Repository{ID: controlOnly, ProjectID: projectID, Name: "Control repository"}))
		selectedProject, _ := selected.Project(projectID)
		selectedProject.DefaultRepositoryID = repoID
		must(selected.PutProject(selectedProject))
		controlProject, _ := control.Project(projectID)
		controlProject.DefaultRepositoryID = controlOnly
		must(control.PutProject(controlProject))

		h := &scheduleHandlers{deps: d}
		repositories := h.issueRepositoriesForBaseline(domain.Issue{ProjectID: projectID})
		if len(repositories) != 1 || repositories[0].ID != repoID {
			t.Fatalf("baseline alignment used the wrong default repository: %+v", repositories)
		}
		target := repositories[0]
		repositories = h.issueRepositoriesForBaseline(domain.Issue{ProjectID: projectID,
			RepositoryIDs: []string{extraID, repoID, extraID, controlOnly}})
		if len(repositories) != 2 || repositories[0].ID != extraID || repositories[1].ID != repoID {
			t.Fatalf("baseline alignment did not retain the authorized repository order: %+v", repositories)
		}

		must(selected.PutSandbox(domain.SandboxProfile{ID: repo.DefaultSandboxProfileID,
			Name: "Selected alignment sandbox", Driver: "native"}))
		controlBefore, controlFound := control.Workflow(engine.BaselineAlignWorkflowID)
		if !h.ensureBaselineAlignWorkflow(domain.ScheduleJob{}) {
			t.Fatal("baseline workflow could not be prepared in the selected catalog")
		}
		workflow, ok := selected.Workflow(engine.BaselineAlignWorkflowID)
		if !ok || !alignWorkflowUsesPlatformAgent(workflow) {
			t.Fatalf("selected alignment workflow has no reserved resolver: %+v", workflow)
		}
		controlAfter, afterFound := control.Workflow(engine.BaselineAlignWorkflowID)
		if controlFound != afterFound || controlBefore.Revision != controlAfter.Revision {
			t.Fatal("preparing the selected workflow wrote into the control catalog")
		}

		active := domain.Run{ID: "selected-existing-align", WorkflowID: engine.BaselineAlignWorkflowID, Status: "waiting",
			Repository: scheduledRepositoryContext(target), ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}
		must(selected.PutRun(active))
		shadow := active
		shadow.ID = "primary-existing-align"
		must(control.PutRun(shadow))
		id, err := h.startBaselineAlignRun(domain.ScheduleJob{}, target, nil, owner.ID)
		if err != nil || id != active.ID {
			t.Fatalf("alignment did not reuse the selected pending run: %q %v", id, err)
		}
		must(h.cancelStaleAlignRuns(repoID))
		resolved, ok := selected.Run(active.ID)
		controlRun, primaryOK := control.Run(shadow.ID)
		if !ok || resolved.Status != "cancelled" || !primaryOK || controlRun.Status != "waiting" {
			t.Fatalf("stale alignment cancellation crossed stores: selected=%s primary=%s", resolved.Status, controlRun.Status)
		}
	})
}
