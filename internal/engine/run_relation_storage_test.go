// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"net/url"
	"os"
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
	testRunRelationsUseSelectedExecutionStores(t,
		openMySQLExecutionFixture(t, "MANTIS_TEST_MYSQL_RUN_RELATIONS_DSN", "mantis_test_execution_run_relations"))
}

func TestPostgresRunRelationsUseSelectedExecutionStores(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_RUN_RELATIONS_DSN")
	if dsn == "" {
		t.Skip("isolated loopback PostgreSQL fixture required")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || target.Path != "/mantis_test_run_relations" ||
		target.Query().Get("sslmode") != "verify-full" {
		t.Fatal("run relations test requires a dedicated PostgreSQL database with verified TLS")
	}
	selected, err := repo.OpenPostgresExecution(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testRunRelationsUseSelectedExecutionStores(t, selected)
}

func testRunRelationsUseSelectedExecutionStores(t *testing.T, selected *repo.Store) {
	t.Helper()
	primary, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(primary.Close)
	const projectID = "run-relations-project"
	wf := domain.WorkflowDefinition{ID: "relation-wf", Nodes: []domain.WorkflowNode{{ID: "work", Type: "script", Script: "false"}}}
	e := NewWithExecutionRuntime(primary, runtime.NewManager(t.TempDir()), nil, nil, ExecutionConfiguration{Issues: selected.IssuesRepo},
		ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo, Artifacts: selected.RunsRepo})
	e.ConfigureExecution("", "", 0, false)
	save := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, store := range []*repo.Store{primary, selected} {
		const ownerID = 83471
		save(t, store.PutUser(domain.User{ID: ownerID, LoginName: "run-relation-owner"}))
		for _, id := range []string{projectID, "primary-project", "other-project", "moved-during-delivery"} {
			save(t, store.PutProject(domain.Project{ID: id, Name: id, OwnerID: ownerID}))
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
	t.Run("worker failure persists task without an HTTP read", func(t *testing.T) {
		run := seed(t, "failed-terminal", func(_, _ *domain.Issue, task *domain.Task) { task.Status = "running" })
		run.Status = "running"
		save(t, selected.PutRun(run))
		e.finishAt(run.ID, run.Generation, "failed", "fixture failure")
		assertStatus(t, selected, run, "todo", "failed")
		assertStatus(t, primary, run, "todo", "failed")
	})
	t.Run("terminal outcome cannot change a task after its issue moved", func(t *testing.T) {
		run := seed(t, "moved-terminal", func(issue, _ *domain.Issue, task *domain.Task) {
			issue.ProjectID, task.Status = "other-project", "running"
		})
		run.Status = "running"
		save(t, selected.PutRun(run))
		e.finishAt(run.ID, run.Generation, "failed", "fixture failure")
		if got, _ := selected.RunState(run.ID); got.Status != "failed" {
			t.Fatalf("moved issue prevented settlement of its original Run: %s", got.Status)
		}
		assertStatus(t, selected, run, "todo", "running")
		assertStatus(t, primary, run, "todo", "failed")
	})
	t.Run("queued cancellation persists task without an HTTP read", func(t *testing.T) {
		run := seed(t, "queued-cancel", func(_, _ *domain.Issue, task *domain.Task) { task.Status = "queued" })
		run.Status = "queued"
		run.Nodes["work"].Status = "pending"
		save(t, selected.PutRun(run))
		save(t, e.Cancel(run.ID))
		if got, _ := selected.RunState(run.ID); got.Status != "cancelled" {
			t.Fatalf("queued run status=%s, want cancelled", got.Status)
		}
		assertStatus(t, selected, run, "todo", "cancelled")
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
	for _, tag := range []string{"delivery", "delivery-moved", "delivery-reopened"} {
		t.Run(tag, func(t *testing.T) {
			run := seed(t, tag, func(issue, _ *domain.Issue, _ *domain.Task) {
				if tag == "delivery-reopened" {
					issue.Status, issue.DeliveryState = "done", "merged"
				}
			})
			run.Status = "running"
			run.Nodes["work"].Status = "succeeded"
			run.WorkflowSnapshot.SandboxSnapshot = &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{Driver: domain.SandboxDriverNative}}
			const mrProject = "project/delivery-"
			const mrIID = 9
			project := mrProject + tag
			run.Repository = domain.RepositoryContext{RepositoryID: tag, GongfengProjectID: project, WorkBranch: "feature/delivery"}
			save(t, selected.PutRun(run))
			lookups := 0
			e.FindBranchMR = func(requestProject, branch string) (domain.DeliveryMR, bool, error) {
				lookups++
				if requestProject != project || branch != run.Repository.WorkBranch {
					t.Fatalf("delivery lookup used %q and %q", requestProject, branch)
				}
				switch tag {
				case "delivery-moved":
					_, err := selected.PatchIssue(run.ExecutionContext.IssueID, func(issue *domain.Issue) error {
						issue.ProjectID = "moved-during-delivery"
						return nil
					})
					if err != nil {
						return domain.DeliveryMR{}, false, err
					}
				case "delivery-reopened":
					if _, err := selected.ReopenDeliveredIssue(run.ExecutionContext.IssueID); err != nil {
						return domain.DeliveryMR{}, false, err
					}
				}
				return domain.DeliveryMR{URL: "https://git.code.oa.com/" + project + "/merge_requests/9",
					Project: project, IID: mrIID, GongfengState: "opened"}, true, nil
			}
			defer func() { e.FindBranchMR = nil }()
			e.finishAt(run.ID, run.Generation, "succeeded", "fixture completed")
			if got, _ := selected.RunState(run.ID); got.Status != "succeeded" || lookups != 1 {
				t.Fatalf("own Run did not settle: status=%s provider lookups=%d", got.Status, lookups)
			}
			key := domain.MRDeliveryKey{Project: project, IID: mrIID}
			if got := primary.MRDeliveryStatesMap([]domain.MRDeliveryKey{key}); len(got) != 0 {
				t.Fatal("the primary store registered the selected Run's delivery")
			}
			assertStatus(t, primary, run, "todo", "failed")
			registered := selected.MRDeliveryStatesMap([]domain.MRDeliveryKey{key})
			if tag != "delivery" {
				assertStatus(t, selected, run, "todo", "completed")
				if len(registered) != 0 {
					t.Fatal("a late delivery registered MR facts after the Issue changed")
				}
				return
			}
			assertStatus(t, selected, run, "done", "completed")
			if got := registered[key]; got.IssueID != run.ExecutionContext.IssueID || got.State != "opened" {
				t.Fatalf("the selected store did not record the MR for the linked Issue: %+v", got)
			}
		})
	}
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
