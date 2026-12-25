// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
	"agentflow/internal/schedulestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type pausedMongoIssueEditor struct {
	*executionmongo.IssuesRepo
	beforeSave func(context.Context, domain.Issue) error
}

func (r pausedMongoIssueEditor) PutIssueAtVersion(ctx context.Context, issue domain.Issue, project, version string, writerID int64) error {
	if err := r.beforeSave(ctx, issue); err != nil {
		return err
	}
	return r.IssuesRepo.PutIssueAtVersion(ctx, issue, project, version, writerID)
}

func TestMongoFixedExecutionIssueDispatchAuthorizationReplayAndListing(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	const staleTitle = "In-flight edit from an older issue version"
	editReady, releaseEdit := make(chan struct{}), make(chan struct{})
	editCtx, cancelEdit := context.WithCancel(ctx)
	defer cancelEdit()
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-mongodb-issue-dispatch-session")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	openAPI := func(database *mongo.Database, name string) (http.Handler, *executionmongo.ExecutionStores, *engine.Engine) {
		t.Helper()
		stores, _, err := executionmongo.OpenExecutionStores(ctx, database, nil)
		if err != nil {
			t.Fatal(err)
		}
		lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
		if err != nil {
			t.Fatal(err)
		}
		api, err := engine.NewFixedRunnerRuntime(runtime.NewManager(t.TempDir()), stores.Workflows, stores.Assets,
			engine.ExecutionConfiguration{Projects: stores.Projects, Accounts: stores.Accounts, Issues: stores.Issues,
				ProjectCredentials: stores.ProjectCredentials, Repositories: stores.Repositories, Runners: stores.Runners},
			engine.ExecutionRuntimeStores{Lifecycle: lifecycle, Instances: stores.Instances, Workspaces: stores.Runs,
				Artifacts: stores.Runs, Timeline: stores.Runs})
		if err != nil {
			t.Fatal(err)
		}
		api.ConfigureExecution(name, name, time.Minute, false)
		var issueStorage issuestore.ContentStore = stores.Issues
		if name == "issue-api-a" {
			issueStorage = pausedMongoIssueEditor{IssuesRepo: stores.Issues, beforeSave: func(_ context.Context, issue domain.Issue) error {
				if issue.Title != staleTitle {
					return nil
				}
				close(editReady)
				select {
				case <-releaseEdit:
					return nil
				case <-editCtx.Done():
					return editCtx.Err()
				}
			}}
		}
		router, background, err := NewFixedExecutionServer(ctx, api, ExecutionHTTPStorage{
			Runs: stores.Runs, Projects: stores.Projects, Accounts: stores.Accounts, Tokens: stores.Tokens,
			Workflows: stores.Workflows, Issues: issueStorage, Repositories: stores.Repositories, ProjectCredentials: stores.ProjectCredentials,
			Assets: stores.Assets, Sandboxes: stores.Assets, Workspaces: stores.Runs, IssueCalendar: stores.Runs, ProjectSchedules: stores.ProjectSchedules,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(background.Stop)
		return router, stores, api
	}
	first, stores, firstEngine := openAPI(db, "issue-api-a")
	client, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Disconnect(ctx); err != nil {
			t.Error(err)
		}
	})
	second, peer, secondEngine := openAPI(client.Database(db.Name()), "issue-api-b")
	identity := func(login string) (domain.User, map[string]string) {
		t.Helper()
		user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || user.ID <= 0 {
			t.Fatalf("create %q identity: %v", login, err)
		}
		raw := "fixture-mongodb-issue-dispatch-" + login
		token := domain.APIToken{ID: login, UserID: user.ID, TokenHash: fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))}
		if err := stores.Tokens.PutAPIToken(token); err != nil {
			t.Fatal(err)
		}
		return user, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, _ := identity("issue-dispatch-owner")
	principal, _ := identity("issue-dispatch-operator")
	writer, writerHeaders := identity("issue-dispatch-writer")
	viewer, viewerHeaders := identity("issue-dispatch-viewer")
	_, outsiderHeaders := identity("issue-dispatch-outsider")
	const project, issueID, flow, sandbox, runner = "dispatch-issue-project", "dispatch-original-issue", "dispatch-issue-loop", "issue-native", "issue-scope-runner"
	err = stores.Projects.PutProject(domain.Project{ID: project, OwnerID: owner.ID, Members: []domain.ProjectMember{
		{UserID: writer.ID, Role: domain.ProjectRoleMember}, {UserID: viewer.ID, Role: domain.ProjectRoleViewer},
		{UserID: principal.ID, Role: domain.ProjectRoleMember},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.RegisterRunner(domain.Runner{ID: runner, OwnerUserID: principal.ID, Status: domain.RunnerStatusOnline,
		RunnerVersion: "99.0.0", NativeSandboxAvailable: true,
		Runtimes:         []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
		SessionTokenHash: fmt.Sprintf("%x", sha256.Sum256([]byte("isolated-issue-dispatch-runner-session")))}, false); err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.SetRunnerSharedProjects(runner, principal.ID, []string{project}); err != nil {
		t.Fatal(err)
	}
	call := func(api http.Handler, method, path string, body any, headers map[string]string, status int, output any) {
		t.Helper()
		resp := requestWithHeaders(t, api, method, path, body, headers)
		if resp.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, resp.Code, status, resp.Body.String())
		}
		if output != nil && json.Unmarshal(resp.Body.Bytes(), output) != nil {
			t.Fatalf("%s %s returned invalid JSON: %s", method, path, resp.Body.String())
		}
	}
	call(first, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandbox, Name: "Issue native", ProjectID: project,
		Driver: domain.SandboxDriverNative}, writerHeaders, http.StatusOK, nil)
	call(first, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: flow, Name: "Issue workflow", ProjectID: project, SandboxProfileID: sandbox,
		Nodes: []domain.WorkflowNode{{ID: "review", Name: "Review", Type: "approval"}}}, writerHeaders, http.StatusOK, nil)
	const title = "Original scoped issue title"
	if err := stores.Issues.PutIssue(domain.Issue{ID: issueID, Title: title, Status: "todo", WorkflowID: flow, ProjectID: project, AssigneeUserID: owner.ID,
		SOPBindings: []domain.IssueSOPBinding{{ID: "review-binding", WorkflowID: flow, AssigneeUserID: principal.ID}},
	}); err != nil {
		t.Fatal(err)
	}
	t.Run("issue_calendar", func(t *testing.T) {
		var capabilities struct {
			IssueCalendarEnabled bool
			SchedulerEnabled     bool
		}
		call(first, http.MethodGet, "/api/capabilities", nil, writerHeaders, http.StatusOK, &capabilities)
		if !capabilities.IssueCalendarEnabled || capabilities.SchedulerEnabled {
			t.Fatal("the native calendar did not advertise its dedicated capability")
		}
		if wf, found := stores.Workflows.Workflow(flow); !found || wf.Status != "published" {
			call(first, http.MethodPost, "/api/workflows/"+flow+"/publish", nil, writerHeaders, http.StatusOK, nil)
		}
		const calendarIssue = "scheduled-local-issue"
		const calendar = "calendar-api-test"
		const calendarRunner = "issue-calendar-runner"
		if err := stores.Runners.RegisterRunner(domain.Runner{ID: calendarRunner, OwnerUserID: principal.ID, Status: domain.RunnerStatusOnline,
			RunnerVersion: "99.0.0", NativeSandboxAvailable: true,
			Runtimes:         []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
			SessionTokenHash: fmt.Sprintf("%x", sha256.Sum256([]byte("isolated-calendar-runner-session")))}, false); err != nil {
			t.Fatal(err)
		}
		if err := stores.Runners.SetRunnerSharedProjects(calendarRunner, principal.ID, []string{project}); err != nil {
			t.Fatal(err)
		}
		if err := stores.Issues.PutIssue(domain.Issue{ID: calendarIssue, Title: "Scheduled local Issue", Status: "todo",
			WorkflowID: flow, ProjectID: project, AssigneeUserID: principal.ID}); err != nil {
			t.Fatal(err)
		}
		base := "/api/projects/" + project + "/issue-schedules"
		itemPath := base + "/" + calendar
		body := map[string]any{"issueId": calendarIssue, "workflowId": flow, "runnerId": calendarRunner, "cron": "* * * * *",
			"enabled": true, "version": 0}
		call(first, http.MethodPut, itemPath, body, viewerHeaders, http.StatusForbidden, nil)
		var saved issuestore.IssueSchedule
		call(first, http.MethodPut, itemPath, body, writerHeaders, http.StatusOK, &saved)
		if saved.ActorID != writer.ID || saved.Version != 1 || saved.NextRunAt.IsZero() || saved.RunnerID != calendarRunner {
			t.Fatalf("normal management API did not return authorized calendar binding: %+v", saved)
		}
		call(second, http.MethodPut, itemPath, body, writerHeaders, http.StatusConflict, nil)
		call(second, http.MethodGet, base, nil, outsiderHeaders, http.StatusForbidden, nil)
		var schedules []issuestore.IssueSchedule
		call(second, http.MethodGet, base, nil, viewerHeaders, http.StatusOK, &schedules)
		if len(schedules) != 1 || schedules[0].ID != calendar {
			t.Fatalf("second API lost the scoped calendar configuration: %+v", schedules)
		}
		tick := func(due time.Time) {
			t.Helper()
			if _, err := db.Collection("execution_issue_schedules").UpdateOne(ctx, bson.M{"_id": calendar},
				bson.M{"$set": bson.M{"next_run_at": due}}); err != nil {
				t.Fatal(err)
			}
			var workers sync.WaitGroup
			for _, worker := range []struct {
				engine *engine.Engine
				stores *executionmongo.ExecutionStores
			}{{firstEngine, stores}, {secondEngine, peer}} {
				workers.Go(func() {
					d := &deps{fixedExecution: true, engine: worker.engine, runnerTeamStore: worker.stores.Runners}
					ExecutionHTTPStorage{Projects: worker.stores.Projects, Issues: worker.stores.Issues, Workflows: worker.stores.Workflows,
						Repositories: worker.stores.Repositories, Accounts: worker.stores.Accounts, IssueCalendar: worker.stores.Runs}.configure(d)
					d.runFixedIssueOccurrence(ctx)
				})
			}
			workers.Wait()
		}
		firstDue := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Minute)
		tick(firstDue)
		var receipt []issuestore.IssueOccurrence
		call(second, http.MethodGet, itemPath+"/occurrences", nil, viewerHeaders, http.StatusOK, &receipt)
		if len(receipt) != 1 || receipt[0].Status != "succeeded" || receipt[0].TaskID == "" || receipt[0].RunID == "" ||
			!receipt[0].ID.DueAt.Equal(firstDue) {
			t.Fatalf("two calendar workers did not publish one original receipt: %+v", receipt)
		}
		original := receipt[0]
		var run domain.Run
		call(second, http.MethodGet, "/api/runs/"+original.RunID, nil, viewerHeaders, http.StatusOK, &run)
		if run.ID != original.RunID || run.ExecutionContext.TaskID != original.TaskID || run.ExecutionContext.IssueID != calendarIssue ||
			run.ExecutionContext.ExecutionRunnerID != calendarRunner || run.ExecutionContext.ScheduleJobID != "" {
			t.Fatalf("calendar readback did not link the regular fixed Runner execution: %+v", run)
		}
		tick(firstDue.Add(time.Minute))
		receipt = nil
		call(first, http.MethodGet, itemPath+"/occurrences", nil, viewerHeaders, http.StatusOK, &receipt)
		if len(receipt) != 2 || receipt[0].Status != "skipped" || receipt[0].Reason != "already_started" ||
			receipt[0].TaskID != "" || receipt[0].RunID != "" || receipt[1].TaskID != original.TaskID || receipt[1].RunID != original.RunID {
			t.Fatalf("a later timer replaced the original Issue run: %+v", receipt)
		}
		body["version"], body["enabled"] = saved.Version, false
		var disabled issuestore.IssueSchedule
		call(second, http.MethodPut, itemPath, body, writerHeaders, http.StatusOK, &disabled)
		if disabled.Enabled || !disabled.NextRunAt.IsZero() || disabled.Version != 2 {
			t.Fatalf("normal disable did not clear the schedule cursor: %+v", disabled)
		}
		stored, err := peer.Runs.ListIssueSchedules(ctx, project)
		if err != nil || len(stored) != 1 || stored[0].Enabled || !stored[0].NextRunAt.IsZero() || stored[0].Version != disabled.Version {
			t.Fatalf("durable schedule cursor differs from the disable receipt: %+v %v", stored, err)
		}
	})
	t.Run("project_schedule", func(t *testing.T) {
		const scheduledProject, scheduledFlow = "project-timer-target", "project-timer-flow"
		const scheduledRunner, scheduledSandbox = "project-timer-runner", "project-timer-sandbox"
		const scheduleID, firstIssue, nextIssue = "project-timer", "project-timer-first", "project-timer-next"
		if err := stores.Projects.PutProject(domain.Project{ID: scheduledProject, OwnerID: principal.ID, Members: []domain.ProjectMember{
			{UserID: writer.ID, Role: domain.ProjectRoleMember}, {UserID: viewer.ID, Role: domain.ProjectRoleViewer},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := stores.Runners.RegisterRunner(domain.Runner{ID: scheduledRunner, OwnerUserID: principal.ID,
			Status: domain.RunnerStatusOnline, RunnerVersion: "99.0.0", NativeSandboxAvailable: true,
			SessionTokenHash: fmt.Sprintf("%x", sha256.Sum256([]byte("isolated-project-timer-session"))),
			Runtimes:         []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
		}, false); err != nil {
			t.Fatal(err)
		}
		if err := stores.Runners.SetRunnerSharedProjects(scheduledRunner, principal.ID, []string{scheduledProject}); err != nil {
			t.Fatal(err)
		}
		call(first, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: scheduledSandbox, Name: "Project timer",
			ProjectID: scheduledProject, Driver: domain.SandboxDriverNative}, writerHeaders, http.StatusOK, nil)
		call(first, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: scheduledFlow, Name: "Project timer review",
			ProjectID: scheduledProject, SandboxProfileID: scheduledSandbox,
			Nodes: []domain.WorkflowNode{{ID: "review", Name: "Review", Type: "approval"}}}, writerHeaders, http.StatusOK, nil)
		call(first, http.MethodPost, "/api/workflows/"+scheduledFlow+"/publish", nil, writerHeaders, http.StatusOK, nil)
		for _, id := range []string{firstIssue, nextIssue} {
			if err := stores.Issues.PutIssue(domain.Issue{ID: id, ProjectID: scheduledProject, WorkflowID: scheduledFlow,
				Status: "todo", Title: id, AssigneeUserID: principal.ID}); err != nil {
				t.Fatal(err)
			}
		}
		base := "/api/projects/" + scheduledProject + "/schedule-jobs"
		item := base + "/" + scheduleID
		history := item + "/occurrences"
		now := time.Now().UTC()
		// Move the saved cursor to due slots without letting the next cron tick race either worker.
		cron := fmt.Sprintf("%d * * * *", (now.Minute()+15)%60)
		body := map[string]any{"name": "Project timer", "workflowId": scheduledFlow, "runnerId": scheduledRunner,
			"cron": cron, "version": 0}
		call(first, http.MethodPut, item, body, writerHeaders, http.StatusBadRequest, nil)
		body["enabled"] = true
		call(first, http.MethodPut, item, body, viewerHeaders, http.StatusForbidden, nil)
		call(second, http.MethodGet, base, nil, outsiderHeaders, http.StatusForbidden, nil)
		call(second, http.MethodGet, history, nil, outsiderHeaders, http.StatusForbidden, nil)
		var saved, replay schedulestore.ProjectSchedule
		call(first, http.MethodPut, item, body, writerHeaders, http.StatusOK, &saved)
		call(second, http.MethodPut, item, body, writerHeaders, http.StatusOK, &replay)
		if saved.Version != 1 || replay.Version != saved.Version || !replay.NextRunAt.Equal(saved.NextRunAt) {
			t.Fatalf("peer schedule replay changed the configuration: %+v / %+v", saved, replay)
		}
		body["name"] = "Stale schedule edit"
		var conflict struct{ Code string }
		call(second, http.MethodPut, item, body, writerHeaders, http.StatusConflict, &conflict)
		if conflict.Code != "project_schedule_changed" {
			t.Fatalf("stale project timer edit did not return its conflict code: %+v", conflict)
		}
		var list []schedulestore.ProjectSchedule
		call(second, http.MethodGet, base, nil, viewerHeaders, http.StatusOK, &list)
		if len(list) != 1 || list[0].ID != scheduleID || list[0].Name != saved.Name || !list[0].Enabled {
			t.Fatalf("viewer did not read the unchanged project schedule: %+v", list)
		}
		key := schedulestore.ProjectScheduleKey{ProjectID: scheduledProject, ScheduleID: scheduleID}
		tick := func(due time.Time) {
			t.Helper()
			change, err := db.Collection("execution_project_schedules").UpdateOne(ctx, bson.M{"_id": key}, bson.M{"$set": bson.M{"next_run_at": due}})
			if err != nil || change.MatchedCount != 1 {
				t.Fatalf("advance isolated project timer to its due slot: %v", err)
			}
			var workers sync.WaitGroup
			for _, worker := range []struct {
				engine *engine.Engine
				stores *executionmongo.ExecutionStores
			}{{firstEngine, stores}, {secondEngine, peer}} {
				workers.Go(func() {
					d := &deps{fixedExecution: true, engine: worker.engine, runnerTeamStore: worker.stores.Runners}
					ExecutionHTTPStorage{Projects: worker.stores.Projects, Issues: worker.stores.Issues, Workflows: worker.stores.Workflows,
						Repositories: worker.stores.Repositories, Accounts: worker.stores.Accounts, ProjectSchedules: worker.stores.ProjectSchedules}.configure(d)
					fixedProjectScheduleHandlers{deps: d, store: worker.stores.ProjectSchedules}.runOccurrence(ctx)
				})
			}
			workers.Wait()
		}
		due := now.Add(-2 * time.Minute).Truncate(time.Minute)
		tick(due)
		var occurrences []schedulestore.ProjectOccurrence
		call(second, http.MethodGet, history, nil, viewerHeaders, http.StatusOK, &occurrences)
		if len(occurrences) != 1 || occurrences[0].ID.Schedule != key || !occurrences[0].ID.DueAt.Equal(due) ||
			occurrences[0].IssueID != firstIssue || occurrences[0].Status != "succeeded" || occurrences[0].TaskID == "" || occurrences[0].RunID == "" {
			t.Fatalf("two native readers did not publish one exact project timer outcome: %+v", occurrences)
		}
		initial := occurrences[0]
		var persisted domain.Run
		var task domain.Task
		call(second, http.MethodGet, "/api/runs/"+initial.RunID, nil, viewerHeaders, http.StatusOK, &persisted)
		call(second, http.MethodGet, "/api/tasks/"+initial.TaskID, nil, viewerHeaders, http.StatusOK, &task)
		if ec := persisted.ExecutionContext; ec.IssueID != firstIssue || ec.TaskID != initial.TaskID || ec.ExecutionRunnerID != scheduledRunner ||
			ec.ResponsibleUserID != principal.ID || task.ScheduleJobID != scheduleID || task.TriggerOrigin != "timer" || task.RunID != initial.RunID {
			t.Fatalf("scheduled Run lost native linkage: %+v", ec)
		}
		if err := stores.Runners.MarkRunnerOffline(scheduledRunner, time.Now()); err != nil {
			t.Fatal(err)
		}
		tick(due.Add(time.Minute))
		var final []schedulestore.ProjectOccurrence
		call(first, http.MethodGet, history, nil, viewerHeaders, http.StatusOK, &final)
		if len(final) != 2 || final[0].IssueID != nextIssue || final[0].Status != "failed" || final[0].Reason != "runner_unavailable" ||
			final[0].TaskID != "" || final[0].RunID != "" || final[1] != initial {
			t.Fatalf("an unavailable Runner changed an earlier receipt or published a new Run: %+v", final)
		}
	})

	path := "/api/issues/" + issueID
	var session struct{ IssueClosureEnabled bool }
	call(first, http.MethodGet, "/api/auth/current", nil, writerHeaders, http.StatusOK, &session)
	if !session.IssueClosureEnabled {
		t.Fatal("the normal execution session did not advertise MongoDB Issue closure")
	}
	dispatch := map[string]string{"runnerId": runner, "dispatchKey": "issue-first-exact"}
	call(first, http.MethodGet, path+"/runs", nil, viewerHeaders, http.StatusOK, nil)
	call(first, http.MethodGet, path+"/runs", nil, outsiderHeaders, http.StatusForbidden, nil)
	call(first, http.MethodPost, path+"/dispatch", dispatch, viewerHeaders, http.StatusForbidden, nil)
	call(first, http.MethodPost, path+"/dispatch", map[string]string{"runnerId": runner}, writerHeaders, http.StatusBadRequest, nil)
	call(first, http.MethodPut, "/api/issues", domain.Issue{ID: issueID, ProjectID: project, Title: "Unauthorized rename"}, viewerHeaders, http.StatusForbidden, nil)

	type outcome struct {
		status int
		body   []byte
	}
	start := make(chan struct{})
	results := make(chan outcome, 2)
	for _, api := range []http.Handler{first, second} {
		go func() {
			<-start
			resp := requestWithHeaders(t, api, http.MethodPost, path+"/dispatch", dispatch, writerHeaders)
			results <- outcome{status: resp.Code, body: resp.Body.Bytes()}
		}()
	}
	close(start)
	var original domain.Task
	for range 2 {
		reply := <-results
		var receipt domain.Task
		if reply.status != http.StatusCreated || json.Unmarshal(reply.body, &receipt) != nil ||
			receipt.RunID == "" || receipt.ID == "" || receipt.IssueID != issueID || receipt.WorkflowID != flow {
			t.Fatalf("concurrent issue dispatch returned an invalid receipt: %d %s", reply.status, reply.body)
		}
		if original.ID != "" && (original.ID != receipt.ID || original.RunID != receipt.RunID) {
			t.Fatalf("independent APIs returned different dispatch identities: %+v %+v", original, receipt)
		}
		original = receipt
	}

	run, ok := peer.Runs.RunState(original.RunID)
	if !ok || run.ExecutionContext.ResponsibleUserID != principal.ID || run.ExecutionContext.ResponsibleUserID == writer.ID ||
		run.ExecutionContext.TaskID != original.ID || run.ExecutionContext.IssueID != issueID ||
		run.ExecutionContext.ExecutionRunnerID != runner || !run.ExecutionContext.ExecutionPinned ||
		!strings.HasPrefix(run.Input, title+"\n\n") || !strings.Contains(run.Input, issueID) ||
		strings.Contains(run.Input, "Unauthorized rename") {
		t.Fatalf("run did not use the authorized title, bound principal and original task/Runner: %+v", run)
	}
	issue, ok := peer.Issues.Issue(issueID)
	if !ok || issue.Status != "in_progress" || issue.LatestTaskID != original.ID || len(issue.Operations) != 1 ||
		issue.Operations[0].ActorUserID != writer.ID {
		t.Fatalf("atomic issue command did not preserve caller and task linkage: %+v", issue)
	}
	var linked []domain.Run
	call(second, http.MethodGet, path+"/runs", nil, viewerHeaders, http.StatusOK, &linked)
	if len(linked) != 1 || linked[0].ID != original.RunID {
		t.Fatalf("authorized issue history did not return the single original run: %+v", linked)
	}
	var visibleTask domain.Task
	var visibleTasks []domain.Task
	call(second, http.MethodGet, "/api/tasks/"+original.ID, nil, viewerHeaders, http.StatusOK, &visibleTask)
	call(second, http.MethodGet, "/api/tasks", nil, viewerHeaders, http.StatusOK, &visibleTasks)
	if visibleTask.ID != original.ID || visibleTask.RunID != original.RunID || !slices.ContainsFunc(visibleTasks, func(task domain.Task) bool {
		return task.ID == original.ID && task.RunID == original.RunID
	}) {
		t.Fatalf("native Task read lost the Issue dispatch links: %+v %+v", visibleTask, visibleTasks)
	}
	call(second, http.MethodGet, "/api/tasks/"+original.ID, nil, outsiderHeaders, http.StatusForbidden, nil)
	call(second, http.MethodGet, "/api/tasks", nil, outsiderHeaders, http.StatusOK, &visibleTasks)
	if len(visibleTasks) != 0 {
		t.Fatalf("unrelated user saw native Issue tasks: %+v", visibleTasks)
	}

	var edited domain.Issue
	call(second, http.MethodPut, "/api/issues", domain.Issue{ID: issueID, ProjectID: project, Title: "New title after commit",
		Status: "todo", LatestTaskID: "stale-form-task"}, writerHeaders, http.StatusOK, &edited)
	if edited.Title != "New title after commit" || edited.Status != "in_progress" || edited.LatestTaskID != original.ID ||
		len(edited.Operations) != 2 || edited.Operations[0].ActorUserID != writer.ID ||
		!strings.Contains(edited.Operations[1].Detail, "标题") || strings.Contains(edited.Operations[1].Detail, "状态") {
		t.Fatalf("stale form prevented a title edit or rewrote its execution state: %+v", edited)
	}
	var replay domain.Task
	call(first, http.MethodPost, path+"/dispatch", dispatch, writerHeaders, http.StatusCreated, &replay)
	if replay.RunID != original.RunID || replay.ID != original.ID {
		t.Fatalf("exact replay depended on the edited title: %+v", replay)
	}
	call(first, http.MethodPost, path+"/dispatch", map[string]string{"runnerId": "unknown-runner", "dispatchKey": dispatch["dispatchKey"]},
		writerHeaders, http.StatusConflict, nil)

	var busy struct{ Code string }
	call(first, http.MethodPost, path+"/close", nil, writerHeaders, http.StatusConflict, &busy)
	if busy.Code != "issue_close_busy" {
		t.Fatalf("close with active Run returned %q", busy.Code)
	}
	call(first, http.MethodPost, path+"/close", nil, viewerHeaders, http.StatusForbidden, nil)
	call(first, http.MethodPost, path+"/reopen", nil, outsiderHeaders, http.StatusForbidden, nil)
	call(first, http.MethodDelete, path+"?force=true", nil, writerHeaders, http.StatusConflict, nil)
	unchanged, ok := peer.Issues.Issue(issueID)
	if !ok || unchanged.Status != "in_progress" || unchanged.LatestTaskID != original.ID {
		t.Fatal("blocked close or deletion changed the persisted issue")
	}

	staleDone := make(chan outcome, 1)
	go func() {
		reply := requestWithHeaders(t, first, http.MethodPut, "/api/issues", domain.Issue{ID: issueID, ProjectID: project,
			Title: staleTitle, Status: "todo", LatestTaskID: "stale-task"}, writerHeaders)
		staleDone <- outcome{status: reply.Code, body: reply.Body.Bytes()}
	}()
	select {
	case <-editReady:
	case <-ctx.Done():
		t.Fatal("writer failed to reach the issue version check")
	}
	var latest domain.Task
	call(second, http.MethodPost, path+"/dispatch", map[string]any{"runnerId": runner, "dispatchKey": "issue-rerun-exact", "rerun": true},
		writerHeaders, http.StatusCreated, &latest)
	if latest.RunID == original.RunID || latest.ID == original.ID || latest.ID == "" {
		t.Fatalf("authorized rerun did not commit a distinct execution: %+v", latest)
	}
	close(releaseEdit)
	stale := <-staleDone
	var failure struct{ Code string }
	if stale.status != http.StatusConflict || json.Unmarshal(stale.body, &failure) != nil || failure.Code != "issue_edit_stale" {
		t.Fatalf("authorized writer's concurrent stale edit returned %d %s", stale.status, stale.body)
	}
	current, ok := peer.Issues.Issue(issueID)
	if !ok || current.LatestTaskID != latest.ID || current.Status != "in_progress" || current.Title != "New title after commit" ||
		len(current.Operations) != 3 || current.Operations[2].Action != "dispatch" || current.Operations[2].ActorUserID != writer.ID {
		t.Fatalf("stale edit rewrote the new dispatch status, linkage, title or audit: %+v", current)
	}

	for _, id := range []string{original.RunID, latest.RunID} {
		run, ok := stores.Runs.RunState(id)
		if !ok {
			t.Fatalf("missing committed Run %q", id)
		}
		if run.Status == "queued" {
			changed, err := stores.Runs.CancelQueuedRun(id)
			if err != nil || !changed {
				t.Fatalf("cancel queued fixture Run %q: %v", id, err)
			}
			continue
		}
		run.Status = "succeeded"
		if err := stores.Runs.PutRun(run); err != nil {
			t.Fatal(err)
		}
	}
	if err := stores.Runners.PutRunnerTask(domain.RunnerTask{ID: "terminal-workspace-cleanup", RunID: original.RunID,
		RunnerID: runner, Provider: "terminal", Action: domain.RunnerTaskActionCleanupRun, Status: domain.RunnerTaskQueued}); err != nil {
		t.Fatal(err)
	}
	var view struct{ Issue issueDeletionView }
	call(second, http.MethodGet, path, nil, viewerHeaders, http.StatusOK, &view)
	if !view.Issue.ClosureAllowed || view.Issue.ReopenAllowed || !view.Issue.DeletionAllowed {
		t.Fatalf("unexpected settled Issue actions: %+v", view.Issue)
	}
	var closed issueDeletionView
	call(first, http.MethodPost, path+"/close", nil, writerHeaders, http.StatusOK, &closed)
	call(second, http.MethodPost, path+"/close", nil, writerHeaders, http.StatusOK, &closed)
	if closed.Status != "closed" || closed.CloseSource != "manual" || closed.AutomationState != "ignored" ||
		closed.LatestTaskID != latest.ID || closed.ClosureAllowed || !closed.ReopenAllowed || !closed.DeletionAllowed ||
		len(closed.Operations) != 4 || closed.Operations[3].Action != "close" || closed.Operations[3].ActorUserID != writer.ID {
		t.Fatalf("repeat closure did not preserve the last Task and one writer decision: %+v", closed)
	}
	call(second, http.MethodPost, path+"/dispatch", map[string]any{"runnerId": runner, "dispatchKey": "new-while-closed", "rerun": true},
		writerHeaders, http.StatusConflict, nil)
	call(second, http.MethodPost, path+"/dispatch", dispatch, writerHeaders, http.StatusCreated, &replay)
	if replay.RunID != original.RunID || replay.ID != original.ID || replay.Status != original.Status {
		t.Fatal("closing the Issue changed the exact dispatch acknowledgement")
	}
	var reopened issueDeletionView
	call(second, http.MethodPost, path+"/reopen", nil, writerHeaders, http.StatusOK, &reopened)
	call(first, http.MethodPost, path+"/reopen", nil, writerHeaders, http.StatusConflict, nil)
	if reopened.Status != "todo" || reopened.CloseSource != "" || reopened.AutomationState != "eligible" ||
		reopened.LatestTaskID != latest.ID || !reopened.ClosureAllowed || reopened.ReopenAllowed ||
		len(reopened.Operations) != 5 || reopened.Operations[4].Action != "reopen" || reopened.Operations[4].ActorUserID != writer.ID {
		t.Fatalf("reopen lost settled history or the operator record: %+v", reopened)
	}
	call(first, http.MethodGet, path+"/runs", nil, viewerHeaders, http.StatusOK, &linked)
	if len(linked) != 2 {
		t.Fatalf("closure and reopen changed the associated Runs: %+v", linked)
	}

	call(first, http.MethodDelete, path+"?force=true", nil, viewerHeaders, http.StatusForbidden, nil)
	var confirmation struct{ DeletionRequiresForce bool }
	call(first, http.MethodDelete, path, nil, writerHeaders, http.StatusConflict, &confirmation)
	if !confirmation.DeletionRequiresForce {
		t.Fatal("execution history deletion did not require explicit force")
	}
	var pending struct{ Deleting bool }
	call(first, http.MethodDelete, path+"?force=true", nil, writerHeaders, http.StatusAccepted, &pending)
	if !pending.Deleting {
		t.Fatal("the first API did not report its durable pending command")
	}
	call(second, http.MethodGet, path, nil, viewerHeaders, http.StatusOK, &view)
	if !view.Issue.DeletionPending || !view.Issue.DeletionRequiresForce || view.Issue.ReopenAllowed || view.Issue.ClosureAllowed {
		t.Fatalf("pending Issue cannot resume with the same force mode: %+v", view.Issue)
	}
	call(second, http.MethodPost, path+"/dispatch", dispatch, writerHeaders, http.StatusConflict, nil)
	call(second, http.MethodPost, path+"/comments", map[string]string{"body": "too late"}, writerHeaders, http.StatusConflict, nil)
	for _, id := range []string{original.RunID, latest.RunID} {
		run, ok := peer.Runs.RunState(id)
		if !ok || run.AdmissionState == "unstarted" {
			continue
		}
		if claimed, err := peer.Runs.ClaimRunWorkspaceCleanup(run.ID, time.Now().UTC()); err != nil || !claimed {
			t.Fatalf("claim cleanup on the fenced Run: %t %v", claimed, err)
		}
		run, _ = peer.Runs.RunState(id)
		done := run.WorkspaceCleanedAt.Add(time.Second)
		if err := peer.Runners.PutRunnerTask(domain.RunnerTask{ID: "proved-cleanup-" + id, RunID: id, RunnerID: runner,
			Provider: "terminal", Action: domain.RunnerTaskActionCleanupRun, Status: domain.RunnerTaskSuccess, CompletedAt: &done}); err != nil {
			t.Fatal(err)
		}
	}
	call(second, http.MethodDelete, path+"?force=true", nil, writerHeaders, http.StatusNoContent, nil)
	call(first, http.MethodDelete, path+"?force=true", nil, writerHeaders, http.StatusNoContent, nil)
	call(first, http.MethodGet, path, nil, viewerHeaders, http.StatusNotFound, nil)
	call(second, http.MethodPut, "/api/issues", domain.Issue{ID: issueID, ProjectID: project, Title: "Reuse old ID"}, writerHeaders, http.StatusConflict, nil)
}
