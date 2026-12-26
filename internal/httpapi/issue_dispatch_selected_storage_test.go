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
		Assets: selected.CatalogRepo, Workflows: selected.CatalogRepo, Repositories: selected.CatalogRepo}
	newRouter := func(admission runstore.Admission) (http.Handler, *engine.Engine) {
		t.Helper()
		e := engine.NewWithExecutionRuntime(control, runtime.NewManager(t.TempDir()), selected.CatalogRepo, selected.CatalogRepo,
			engine.ExecutionConfiguration{Accounts: selected.UsersRepo, Issues: selected.IssuesRepo, Projects: selected.ProjectsRepo},
			engine.ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: admission, Artifacts: selected.RunsRepo, Timeline: selected.RunsRepo})
		e.ConfigureExecution("selected-dispatch-http", "fixture-host", time.Minute, false)
		handler, bg := NewWithNotificationsAndBackground(t.Context(), control, e, nil, "", "", notification.New(control), BackgroundOptions{ExecutionStorage: storage})
		t.Cleanup(bg.Stop)
		return handler, e
	}
	mixed, _ := newRouter(control.RunsRepo)
	route := "/api/issues/" + firstID + "/dispatch"
	requestJSONAuthed[map[string]any](t, mixed, operator, http.MethodPost, route, nil, http.StatusServiceUnavailable)
	before, _ := selected.Issue(firstID)
	if selected.IssueHasTask(firstID) || before.LatestTaskID != "" || before.Status != "todo" {
		t.Fatalf("mixed admission changed the selected issue: %+v", before)
	}
	handler, execution := newRouter(selected.RunsRepo)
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
}
