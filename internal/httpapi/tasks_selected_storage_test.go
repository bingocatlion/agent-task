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

func TestTaskViewsShowTerminalRunsWithinIssueScope(t *testing.T) {
	t.Run("read-only", func(t *testing.T) { testTaskViewsShowTerminalRun(t, true) })
	t.Run("writable", func(t *testing.T) { testTaskViewsShowTerminalRun(t, false) })
}

func testTaskViewsShowTerminalRun(t *testing.T, readOnly bool) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "task-projection-readonly-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	primary, selected := cvAStore(t), cvAStore(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const projectID = "readonly-task-project"
	owner := domain.User{ID: 90244, LoginName: "readonly-task-owner"}
	issue := domain.Issue{ID: "readonly-task-issue", ProjectID: projectID, Title: "Read-only task issue", Status: "in_progress"}
	otherIssue := domain.Issue{ID: "other-readonly-issue", ProjectID: projectID, Title: "Other issue", Status: "in_progress"}
	movedIssue := domain.Issue{ID: "moved-readonly-issue", ProjectID: projectID, Title: "Moved issue", Status: "in_progress"}
	movedRun := domain.Run{ID: "moved-readonly-run", Status: "succeeded",
		ExecutionContext: domain.TelemetryContext{IssueID: movedIssue.ID, ProjectID: "previous-task-project"}}
	run := domain.Run{ID: "readonly-completed-run", Status: "succeeded",
		ExecutionContext: domain.TelemetryContext{IssueID: issue.ID, ProjectID: projectID}}
	failing := domain.Run{ID: "readonly-draining-run", Status: "failed",
		ExecutionContext: domain.TelemetryContext{IssueID: issue.ID, ProjectID: projectID},
		Nodes:            map[string]*domain.NodeRun{"draining": {NodeID: "draining", Status: "pending_input"}}}
	for _, store := range []*repo.Store{primary, selected} {
		must(store.PutUser(owner))
		must(store.PutProject(domain.Project{ID: projectID, Name: "Read-only Task project", OwnerID: owner.ID}))
		must(store.PutIssue(issue))
		must(store.PutIssue(otherIssue))
		must(store.PutIssue(movedIssue))
	}
	must(selected.PutRun(run))
	must(selected.PutRun(failing))
	must(selected.PutRun(movedRun))
	shadow := run
	shadow.Status = "failed"
	must(primary.PutRun(shadow))
	must(primary.PutTask(domain.Task{ID: "readonly-completed-task", IssueID: issue.ID, RunID: run.ID, Status: "failed"}))
	must(selected.PutTask(domain.Task{ID: "readonly-completed-task", IssueID: issue.ID, RunID: run.ID, Status: "running"}))
	must(selected.PutTask(domain.Task{ID: "readonly-draining-task", IssueID: issue.ID, RunID: failing.ID, Status: "running"}))
	must(selected.PutTask(domain.Task{ID: "readonly-other-issue-task", IssueID: otherIssue.ID, RunID: run.ID, Status: "running"}))
	must(selected.PutTask(domain.Task{ID: "readonly-moved-issue-task", IssueID: movedIssue.ID, RunID: movedRun.ID, Status: "running"}))

	// Use the actual Task routes with and without reconciliation privileges.
	if readOnly {
		must(selected.DB.Exec(`CREATE TRIGGER reject_task_reconciliation BEFORE UPDATE ON tasks
			BEGIN SELECT RAISE(ABORT, 'task_rows_readonly'); END`).Error)
		must(selected.DB.Exec(`CREATE TRIGGER reject_issue_reconciliation BEFORE UPDATE ON issues
			BEGIN SELECT RAISE(ABORT, 'issue_rows_readonly'); END`).Error)
	}
	execution := engine.New(primary, runtime.NewManager(t.TempDir()))
	router, background := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "", notification.New(primary),
		BackgroundOptions{ExecutionStorage: ExecutionHTTPStorage{
			Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo, Runs: selected.RunsRepo,
		}})
	t.Cleanup(background.Stop)

	list := requestJSONAuthed[[]domain.Task](t, router, owner, http.MethodGet, "/api/tasks", nil, http.StatusOK)
	observed := make(map[string]string)
	for _, task := range list {
		observed[task.ID] = task.Status
	}
	if observed["readonly-completed-task"] != "completed" || observed["readonly-draining-task"] != "running" ||
		observed["readonly-other-issue-task"] != "running" || observed["readonly-moved-issue-task"] != "" {
		t.Fatalf("Task list did not keep the selected Run and issue scope: %v", observed)
	}

	get := func(id string) string {
		t.Helper()
		return requestJSONAuthed[domain.Task](t, router, owner, http.MethodGet, "/api/tasks/"+id, nil, http.StatusOK).Status
	}
	requestJSONAuthed[map[string]any](t, router, owner, http.MethodGet, "/api/tasks/readonly-moved-issue-task", nil, http.StatusForbidden)
	if status := get("readonly-completed-task"); status != "completed" {
		t.Fatalf("Task detail returned %q, want completed", status)
	}
	// Only the last active node changes. The Run is already failed and direct
	// Task writes remain denied. The next GET must observe the new state.
	must(selected.DB.Table("run_nodes").Where("run_id = ? AND node_id = ?", failing.ID, "draining").
		Update("status", "cancelled").Error)
	if status := get("readonly-draining-task"); status != "failed" {
		t.Fatalf("drained Task detail returned %q, want failed", status)
	}
	completed := "completed"
	if readOnly {
		completed = "running"
	}
	for id, expected := range map[string]string{
		"readonly-completed-task": completed, "readonly-other-issue-task": "running", "readonly-moved-issue-task": "running",
	} {
		if stored, _ := selected.Task(id); stored.Status != expected {
			t.Fatalf("task %s persisted status %q, want %q", id, stored.Status, expected)
		}
	}
	for _, issue := range []domain.Issue{otherIssue, movedIssue} {
		if stored, _ := selected.Issue(issue.ID); stored.LatestTaskID != "" || stored.Status != issue.Status {
			t.Fatalf("reconciliation changed an out-of-scope Issue: %+v", stored)
		}
	}
	if stored, _ := primary.Task("readonly-completed-task"); stored.Status != "failed" {
		t.Fatalf("read projection touched the primary Task: %+v", stored)
	}
}
