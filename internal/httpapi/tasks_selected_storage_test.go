// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestTaskViewsAndSettlementUseSelectedExecutionStores(t *testing.T) {
	testTaskSelectedStore(t, cvAStore(t))
}

func TestTaskViewsUseSelectedMySQL(t *testing.T) {
	testTaskSelectedStore(t, openSelectedMySQLFixture(t))
}

func TestTaskViewsUseSelectedPostgres(t *testing.T) {
	testTaskSelectedStore(t, openSelectedPostgresFixture(t))
}

func testTaskSelectedStore(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-task-fixture")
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
		projectID = "selected-task-project"
		issueID   = "selected-task-issue"
		taskID    = "selected-task"
		runID     = "selected-task-run"
	)
	owner := domain.User{ID: 90135, LoginName: "selected-task-owner"}
	project := domain.Project{ID: projectID, Name: "Task project", OwnerID: owner.ID}
	issue := domain.Issue{ID: issueID, ProjectID: projectID, Title: "Issue in both stores", Status: "in_progress"}
	must(control.PutUser(owner))
	must(control.PutProject(project))
	must(control.PutIssue(issue))
	must(selected.PutUser(owner))
	must(selected.PutProject(project))
	must(selected.PutIssue(issue))
	must(control.PutRun(domain.Run{ID: "control-task-run", Status: "succeeded", ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}))
	must(control.PutTask(domain.Task{ID: taskID, RunID: "control-task-run", IssueID: issueID, Status: "running"}))
	must(control.PutTask(domain.Task{ID: "control-only-task", RunID: "control-task-run", IssueID: issueID, Status: "running"}))
	run := domain.Run{ID: runID, Status: "cancelled", ExecutionContext: domain.TelemetryContext{ProjectID: projectID}, Nodes: map[string]*domain.NodeRun{
		"active": {NodeID: "active", Status: "pending_input"},
	}}
	must(selected.PutRun(run))
	must(selected.PutTask(domain.Task{ID: taskID, RunID: runID, IssueID: issueID, Status: "running"}))

	newRouter := func(storage ExecutionHTTPStorage) http.Handler {
		t.Helper()
		execution := engine.New(control, runtime.NewManager(t.TempDir()))
		handler, background := NewWithNotificationsAndBackground(t.Context(), control, execution, nil, "", "", notification.New(control), BackgroundOptions{ExecutionStorage: storage})
		t.Cleanup(background.Stop)
		return handler
	}
	storage := ExecutionHTTPStorage{Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo, Runs: selected.RunsRepo}
	router := newRouter(storage)
	tasks := requestJSONAuthed[[]domain.Task](t, router, owner, http.MethodGet, "/api/tasks", nil, http.StatusOK)
	if len(tasks) != 1 || tasks[0].ID != taskID || tasks[0].RunID != runID || tasks[0].Status != "running" {
		t.Fatalf("task list must use the selected run even when a node is still active: %+v", tasks)
	}
	got := requestJSONAuthed[domain.Task](t, router, owner, http.MethodGet, "/api/tasks/"+taskID, nil, http.StatusOK)
	if got.RunID != runID || got.Status != "running" {
		t.Fatalf("task detail returned the shadow record: %+v", got)
	}
	requestJSONAuthed[map[string]any](t, router, owner, http.MethodGet, "/api/tasks/control-only-task", nil, http.StatusNotFound)

	run.Nodes["active"].Status = "cancelled"
	must(selected.PutRun(run))
	if persisted, _ := selected.Task(taskID); persisted.Status != "cancelled" {
		t.Fatalf("the last draining node did not settle the selected Task: %+v", persisted)
	}
	reconciler := &tasksHandlers{deps: &deps{repo: control, issueStore: selected.IssuesRepo, runHTTP: selected.RunsRepo}}
	reconciler.settleIssueTasks(issueID)
	reconciler.syncTasks()
	got = requestJSONAuthed[domain.Task](t, router, owner, http.MethodGet, "/api/tasks/"+taskID, nil, http.StatusOK)
	controlTask, _ := control.Task(taskID)
	controlIssue, _ := control.Issue(issueID)
	selectedIssue, _ := selected.Issue(issueID)
	if got.Status != "cancelled" || selectedIssue.LatestTaskID != taskID ||
		controlTask.Status != "running" || controlIssue.LatestTaskID != "" {
		t.Fatalf("settlement crossed execution stores: task=%+v controlTask=%+v", got, controlTask)
	}
	storage.Runs = control.RunsRepo
	mixed := newRouter(storage)
	requestJSONAuthed[map[string]any](t, mixed, owner, http.MethodGet, "/api/tasks", nil, http.StatusServiceUnavailable)
}

func TestTaskReconciliationDoesNotTreatUnavailableRunsAsDeleted(t *testing.T) {
	store := cvAStore(t)
	issue := domain.Issue{ID: "task-state-outage-issue", ProjectID: "platform", Title: "Task state outage", Status: "in_progress"}
	run := domain.Run{ID: "task-state-outage-run", Status: "running", ExecutionContext: domain.TelemetryContext{ProjectID: issue.ProjectID}}
	task := domain.Task{ID: "task-state-outage-task", IssueID: issue.ID, RunID: run.ID, Status: "running"}
	if err := store.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if err := store.PutTask(task); err != nil {
		t.Fatal(err)
	}
	if err := store.DB.Exec("DROP TABLE run_nodes").Error; err != nil {
		t.Fatal(err)
	}
	reconciler := &tasksHandlers{deps: &deps{repo: store}}
	reconciler.syncTasks()
	stored, _ := store.Task(task.ID)
	unchanged, _ := store.Issue(issue.ID)
	if stored.Status != "running" || unchanged.LatestTaskID != "" || unchanged.Status != issue.Status {
		t.Fatalf("unavailable run reads changed task %q or issue %q", stored.Status, unchanged.Status)
	}
}
