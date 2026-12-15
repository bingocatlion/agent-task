// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestProjectScheduleRoutesUseSelectedStore(t *testing.T) {
	for _, name := range []string{"Default", "Injected"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
			t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "true")
			t.Setenv("AGENTFLOW_SESSION_SECRET", "project-schedule-test-session-secret")

			fixture, owner := workbenchFixture(t)
			app, selected := fixture.repo, fixture.repo
			opts := BackgroundOptions{}
			if name == "Injected" {
				var err error
				selected, err = repo.OpenTest()
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(selected.Close)
				opts.ExecutionStorage.Schedules = selected.CatalogRepo
			}
			const project, foreignProject = "workbench", "schedule-foreign-project"
			const jobID, workflowID = "schedule-store-route-job", "schedule-store-route-flow"

			for _, login := range []string{"schedule-store-viewer", "schedule-store-outsider"} {
				if err := app.PutUser(domain.User{LoginName: login}); err != nil {
					t.Fatal(err)
				}
			}
			viewer, _ := app.UserByLoginName("schedule-store-viewer")
			outsider, _ := app.UserByLoginName("schedule-store-outsider")
			memberProject, _ := app.Project(project)
			memberProject.Members = []domain.ProjectMember{{UserID: viewer.ID, Role: "viewer"}}
			if err := app.PutProject(memberProject); err != nil {
				t.Fatal(err)
			}
			if err := app.PutProject(domain.Project{ID: foreignProject, Name: "Unrelated", OwnerID: outsider.ID}); err != nil {
				t.Fatal(err)
			}
			if selected != app {
				if err := selected.PutProject(memberProject); err != nil {
					t.Fatal(err)
				}
				if err := app.PutScheduleJob(domain.ScheduleJob{ID: jobID, ProjectID: foreignProject, OwnerUserID: outsider.ID, Name: "Primary store sentinel", SkipDispatch: true}); err != nil {
					t.Fatal(err)
				}
			}
			if err := app.PutWorkflow(domain.WorkflowDefinition{ID: workflowID, Name: "Schedule LOOP", ProjectID: project, SandboxProfileID: "test-native", Version: 1}); err != nil {
				t.Fatal(err)
			}
			router, bg := NewWithNotificationsAndBackground(t.Context(), app, engine.New(app, runtime.NewManager(t.TempDir())),
				tracker.NewService(), "", "", notification.New(app), opts)
			t.Cleanup(bg.Stop)

			const jobs = "/api/schedule-jobs"
			created := requestJSONAuthed[domain.ScheduleJob](t, router, owner, http.MethodPost, jobs,
				domain.ScheduleJob{ID: jobID, ProjectID: project, Name: "Dispatch checks", WorkflowID: workflowID, Cron: "15 8 * * 1", IntervalSec: 3600, LastTraceID: "client-trace"}, http.StatusOK)
			if created.ID != jobID || created.OwnerUserID != owner.ID || created.Cron != "15 8 * * 1" || created.IntervalSec != 0 || created.LastTraceID != "" {
				t.Fatalf("saved job did not preserve authorized identity and cron: %+v", created)
			}
			toggled := requestJSONAuthed[domain.ScheduleJob](t, router, owner, http.MethodPost, jobs+"/"+jobID+"/enabled",
				map[string]bool{"enabled": false}, http.StatusOK)
			if toggled.Enabled || toggled.Cron != created.Cron || toggled.OwnerUserID != owner.ID {
				t.Fatalf("toggle rewrote project schedule definition: %+v", toggled)
			}
			foundJob := func(jobs []domain.ScheduleJob) bool {
				return slices.ContainsFunc(jobs, func(job domain.ScheduleJob) bool { return job.ID == jobID })
			}
			if all := requestJSONAuthed[[]domain.ScheduleJob](t, router, viewer, http.MethodGet, jobs, nil, http.StatusOK); !foundJob(all) {
				t.Fatalf("project viewer did not receive the selected schedule: %+v", all)
			}
			if all := requestJSONAuthed[[]domain.ScheduleJob](t, router, outsider, http.MethodGet, jobs, nil, http.StatusOK); foundJob(all) {
				t.Fatalf("unrelated project owner read the selected schedule: %+v", all)
			}
			bootstrap := requestJSONAuthed[struct {
				Jobs []domain.ScheduleJob `json:"scheduleJobs"`
			}](t, router, owner, http.MethodGet, "/api/bootstrap", nil, http.StatusOK)
			if !foundJob(bootstrap.Jobs) {
				t.Fatal("bootstrap did not read the selected schedule store")
			}
			for _, actor := range []domain.User{viewer, outsider} {
				if status := scheduleAuthzStatus(t, router, actor, http.MethodPost, jobs+"/"+jobID+"/run", nil); status != http.StatusForbidden {
					t.Fatalf("%s triggered the selected schedule: %d", actor.LoginName, status)
				}
			}

			run := requestJSONAuthed[domain.ScheduleJob](t, router, owner, http.MethodPost, jobs+"/"+jobID+"/run", nil, http.StatusAccepted)
			if run.LastTraceID == "" || run.LastStatus != "running" {
				t.Fatalf("manual execution did not return its persisted claim: %+v", run)
			}
			historyPath := "/api/schedule-job-executions?jobId=" + jobID
			deadline := time.Now().Add(3 * time.Second)
			for {
				history := requestJSONAuthed[[]domain.ScheduleJobExecution](t, router, viewer, http.MethodGet, historyPath, nil, http.StatusOK)
				if len(history) != 1 || history[0].TraceID != run.LastTraceID || history[0].TriggerOrigin != "manual_run" {
					t.Fatalf("claim and its history are not in the same store: %+v", history)
				}
				if history[0].Status == "success" {
					break
				}
				if history[0].Status != "running" || time.Now().After(deadline) {
					t.Fatalf("manual schedule execution did not complete: %+v", history)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if status := scheduleAuthzStatus(t, router, outsider, http.MethodGet, historyPath, nil); status != http.StatusForbidden {
				t.Fatalf("unrelated owner read a schedule execution: %d", status)
			}
			dashboard := requestJSONAuthed[scheduleExecutionDashboard](t, router, viewer, http.MethodGet,
				"/api/schedule-job-executions/dashboard?projectId="+project+"&status=success&q=dispatch", nil, http.StatusOK)
			if dashboard.Total != 1 || dashboard.Records != 1 || dashboard.Overview.Current.Success != 1 {
				t.Fatalf("dashboard did not use selected history: %+v", dashboard)
			}
			requestJSONAuthed[map[string]bool](t, router, owner, http.MethodDelete, jobs+"/"+jobID, nil, http.StatusOK)
			if _, found := selected.ScheduleJob(jobID); found || selected.CountScheduleJobExecutions([]string{jobID}) != 0 {
				t.Fatal("deleting a schedule left selected definition or history")
			}
			if selected != app {
				sentinel, found := app.ScheduleJob(jobID)
				if !found || sentinel.ProjectID != foreignProject || sentinel.LastTraceID != "" || app.CountScheduleJobExecutions([]string{jobID}) != 0 {
					t.Fatalf("schedule routes touched the application SQL sentinel: %+v", sentinel)
				}
			}
		})
	}
}
