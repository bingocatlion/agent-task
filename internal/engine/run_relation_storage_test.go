// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestRunRelationsUseSelectedExecutionStores(t *testing.T) {
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testRunRelationsUseSelectedExecutionStores(t, selected)
}

func TestMySQLRunRelationsUseSelectedExecutionStores(t *testing.T) {
	testRunRelationsUseSelectedExecutionStores(t, openMySQLExecutionAccountFixture(t))
}

func testRunRelationsUseSelectedExecutionStores(t *testing.T, selected *repo.Store) {
	t.Helper()
	primary, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(primary.Close)
	const projectID = "welcome"
	wf := domain.WorkflowDefinition{ID: "relation-wf", Nodes: []domain.WorkflowNode{{ID: "work", Type: "script", Script: "false"}}}
	e := NewWithExecutionRuntime(primary, runtime.NewManager(t.TempDir()), nil, nil, ExecutionConfiguration{Issues: selected.IssuesRepo},
		ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo})
	e.ConfigureExecution("", "", 0, false)
	save := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	seed := func(t *testing.T, tag string, edit func(*domain.Issue, *domain.Issue, *domain.Task)) domain.Run {
		t.Helper()
		run := domain.Run{ID: "run-rel-" + tag, Status: "failed", WorkflowID: wf.ID, WorkflowSnapshot: wf,
			ExecutionContext: domain.TelemetryContext{ProjectID: projectID, IssueID: "issue-rel-" + tag, TaskID: "task-rel-" + tag},
			Nodes:            map[string]*domain.NodeRun{"work": {NodeID: "work", Status: "failed", Attempt: 1}}}
		chosen := domain.Issue{ID: run.ExecutionContext.IssueID, ProjectID: projectID, Title: "Selected issue", Status: "todo"}
		shade := chosen
		shade.Title, shade.ProjectID = "Primary issue", "primary-project"
		task := domain.Task{ID: run.ExecutionContext.TaskID, IssueID: chosen.ID, RunID: run.ID, Status: "failed"}
		shadowTask := task
		if edit != nil {
			edit(&chosen, &shade, &task)
		}
		save(t, selected.PutIssue(chosen))
		save(t, primary.PutIssue(shade))
		save(t, selected.PutTask(task))
		save(t, primary.PutTask(shadowTask))
		save(t, selected.PutRun(run))
		return run
	}
	assertStatus := func(t *testing.T, store *repo.Store, r domain.Run, issueStatus, taskStatus string) {
		t.Helper()
		issue, issueOK := store.Issue(r.ExecutionContext.IssueID)
		task, taskOK := store.Task(r.ExecutionContext.TaskID)
		if !issueOK || !taskOK || issue.Status != issueStatus || task.Status != taskStatus {
			t.Fatalf("issue=%q found=%t, task=%q found=%t; want %q and %q", issue.Status, issueOK, task.Status, taskOK, issueStatus, taskStatus)
		}
	}
	closeInGongfeng := func(i *domain.Issue) {
		i.Source = "gongfeng"
		i.ExternalRef = &domain.ExternalRef{ExternalType: "gongfeng", ExternalID: i.ID, ExternalState: "closed"}
	}

	t.Run("pass updates selected links", func(t *testing.T) {
		run := seed(t, "pass", nil)
		save(t, e.Pass(run.ID, "work", "confirmed"))
		assertStatus(t, selected, run, "in_progress", "running")
		assertStatus(t, primary, run, "todo", "failed")
	})
	t.Run("alternate lifecycle supplies its issue store", func(t *testing.T) {
		run := seed(t, "lifecycle-only", nil)
		worker := NewWithExecutionRuntime(primary, runtime.NewManager(t.TempDir()), nil, nil, ExecutionConfiguration{},
			ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo})
		worker.ConfigureExecution("", "", 0, false)
		save(t, worker.Pass(run.ID, "work", ""))
		assertStatus(t, selected, run, "in_progress", "running")
		assertStatus(t, primary, run, "todo", "failed")
	})
	t.Run("selected closed issue blocks control", func(t *testing.T) {
		run := seed(t, "closed", func(chosen, _ *domain.Issue, _ *domain.Task) { closeInGongfeng(chosen) })
		if err := e.Pass(run.ID, "work", ""); !errors.Is(err, errGongfengIssueClosed) {
			t.Fatalf("selected closed issue decision=%v", err)
		}
		got, ok := selected.RunState(run.ID)
		if !ok || got.Status != "failed" {
			t.Fatalf("run settled despite the closed issue: %q", got.Status)
		}
		assertStatus(t, primary, run, "todo", "failed")
	})
	t.Run("primary closed issue does not block retry", func(t *testing.T) {
		run := seed(t, "retry", func(_, shadow *domain.Issue, _ *domain.Task) { closeInGongfeng(shadow) })
		save(t, e.Retry(run.ID, "work", "try again", ""))
		assertStatus(t, selected, run, "in_progress", "running")
		assertStatus(t, primary, run, "closed", "failed")
	})
	t.Run("task owned by another run stays intact", func(t *testing.T) {
		run := seed(t, "reassigned", func(_, _ *domain.Issue, task *domain.Task) { task.RunID = "another-run" })
		save(t, e.Pass(run.ID, "work", ""))
		assertStatus(t, selected, run, "in_progress", "failed")
		assertStatus(t, primary, run, "todo", "failed")
	})
	t.Run("moved selected issue blocks control", func(t *testing.T) {
		run := seed(t, "moved", func(chosen, _ *domain.Issue, _ *domain.Task) { chosen.ProjectID = "other-project" })
		if err := e.Pass(run.ID, "work", ""); err == nil {
			t.Fatal("control changed a run after its issue moved outside the project")
		}
		assertStatus(t, selected, run, "todo", "failed")
		assertStatus(t, primary, run, "todo", "failed")
	})
	t.Run("late projection cannot reverse a terminal result", func(t *testing.T) {
		run := seed(t, "late", nil)
		stale := run
		stale.Status = "running"
		task, _ := selected.Task(run.ExecutionContext.TaskID)
		save(t, selected.TasksRepo.UpdateTaskStatusFromRun(task, stale, "running"))
		assertStatus(t, selected, run, "todo", "failed")
	})
	t.Run("delete preserves terminal outcome in selected store", func(t *testing.T) {
		run := seed(t, "delete", nil)
		run.Status = "succeeded"
		run.Nodes["work"].Status = "succeeded"
		save(t, selected.PutRun(run))
		save(t, e.DeleteRun(run.ID))
		assertStatus(t, selected, run, "todo", "completed")
		assertStatus(t, primary, run, "todo", "failed")
	})
}
