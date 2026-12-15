// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestStartReservedIssueRunConsumesGenerationOnce(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const projectID, issueID, taskID, workflowID = "reserved-project", "reserved-issue", "reserved-task", "reserved-loop"
	if err := store.PutProject(domain.Project{ID: projectID, Name: "Reserved project", OwnerID: 7}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: "Reserved issue", Status: "todo"}); err != nil {
		t.Fatal(err)
	}
	workflow := domain.WorkflowDefinition{
		ID: workflowID, Name: "Reserved LOOP", SandboxProfileID: "test-native",
		Nodes: []domain.WorkflowNode{{ID: "gate", Name: "Review", Type: "approval", MaxAttempts: 1}},
	}
	if err := store.PutWorkflow(workflow); err != nil {
		t.Fatal(err)
	}
	proposed := domain.Task{ID: taskID, IssueID: issueID, WorkflowID: workflowID, Status: "queued", DispatchMode: "primary"}
	first, created, err := store.ReserveIssueDispatchAttempt(t.Context(), proposed, projectID)
	if err != nil || !created {
		t.Fatalf("reserve original dispatch: %+v %v", first, err)
	}
	if err := store.RecordIssueDispatchFailure(t.Context(), first, projectID, true); err != nil {
		t.Fatal(err)
	}
	current, created, err := store.ReserveIssueDispatchAttempt(t.Context(), proposed, projectID)
	if err != nil || !created || current.DispatchGeneration <= first.DispatchGeneration {
		t.Fatalf("reserve next dispatch: %+v %v", current, err)
	}
	engine := New(store, runtime.NewManager(t.TempDir()))
	engine.ConfigureExecution("reserved-api", "reserved-host", time.Minute, false)
	target := domain.TelemetryContext{ProjectID: projectID, IssueID: issueID, TaskID: taskID, ResponsibleUserID: 7}
	assertRefused := func(generation int64) {
		t.Helper()
		run, err := engine.StartReservedIssueRun(t.Context(), workflowID, "Existing work", nil, target, generation)
		if app, ok := apperr.As(err); !ok || app.Kind != apperr.Conflict || run.ID != "" {
			t.Fatalf("generation %d returned %+v, %v", generation, run, err)
		}
	}
	assertRefused(first.DispatchGeneration)
	if task, found := store.Task(taskID); !found || task.RunID != "" || task.DispatchGeneration != current.DispatchGeneration {
		t.Fatalf("stale engine request changed the Task: %+v", task)
	}

	run, err := engine.StartReservedIssueRun(t.Context(), workflowID, "Existing work", nil, target, current.DispatchGeneration)
	if err != nil || run.ID == "" || run.IssueDispatchGeneration != 0 || run.ExecutionContext.TaskID != taskID {
		t.Fatalf("ordinary engine start did not return a committed Run: %+v %v", run, err)
	}
	assertRefused(current.DispatchGeneration)
	task, found := store.Task(taskID)
	if !found || task.RunID != run.ID || task.Status != "running" || task.DispatchGeneration != current.DispatchGeneration {
		t.Fatalf("engine start did not bind the original reservation: %+v", task)
	}
	issue, found := store.Issue(issueID)
	if !found || issue.LatestTaskID != taskID || issue.Status != "in_progress" {
		t.Fatalf("engine start did not commit the Issue state: %+v", issue)
	}
	if runs := store.Runs(); len(runs) != 1 || runs[0].ID != run.ID {
		t.Fatalf("stale or repeated start published another Run: %+v", runs)
	}
}
