// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/executionstorage"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
)

const (
	archiveHTTPProject = "archive-http-project"
	archiveHTTPFlow    = "archive-http-flow"
	archiveHTTPRunner  = "archive-http-runner"
	archiveHTTPJob     = "archive-http-job"
)

func TestProjectArchiveHTTPSerializesNewWork(t *testing.T) {
	for _, scenario := range []string{"keyed_dispatch", "schedule_toggle", "schedule_save"} {
		t.Run(scenario, func(t *testing.T) {
			first, second, archiver, writer, owner := newProjectArchiveHTTPFixture(t)
			archiveRequest := authedRequest(t, httptest.NewRequest(http.MethodDelete, "/api/projects/"+archiveHTTPProject, nil), owner)
			var method, path string
			var body any
			var accepted int
			switch scenario {
			case "keyed_dispatch":
				method, path, accepted = http.MethodPost, "/api/runs/dispatch", http.StatusCreated
				body = map[string]string{"projectId": archiveHTTPProject, "workflowId": archiveHTTPFlow, "runnerId": archiveHTTPRunner, "dispatchKey": "archive-http-dispatch"}
			case "schedule_toggle":
				method, path, accepted = http.MethodPost, "/api/schedule-jobs/"+archiveHTTPJob+"/enabled", http.StatusOK
				body = map[string]bool{"enabled": true}
			case "schedule_save":
				job, exists := first.ScheduleJob(archiveHTTPJob)
				if !exists {
					t.Fatal("missing schedule fixture")
				}
				job.Enabled = true
				method, path, accepted, body = http.MethodPut, "/api/schedule-jobs", http.StatusOK, job
			}
			payload, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			workRequest := authedRequest(t, httptest.NewRequest(method, path, bytes.NewReader(payload)), owner)
			workRequest.Header.Set("Content-Type", "application/json")
			start := make(chan struct{})
			archiveResponses := make(chan *httptest.ResponseRecorder, 1)
			workResponses := make(chan *httptest.ResponseRecorder, 1)
			send := func(h http.Handler, request *http.Request, done chan<- *httptest.ResponseRecorder) {
				<-start
				reply := httptest.NewRecorder()
				h.ServeHTTP(reply, request)
				done <- reply
			}
			go send(archiver, archiveRequest, archiveResponses)
			go send(writer, workRequest, workResponses)
			close(start)
			archive, work := <-archiveResponses, <-workResponses
			project, found := second.Project(archiveHTTPProject)
			if !found {
				t.Fatal("the concurrent requests lost the project")
			}
			switch {
			case work.Code == accepted:
				if archive.Code != http.StatusConflict || project.ArchivedAt != nil {
					t.Fatalf("accepted work did not block archiving: HTTP %d / %d", work.Code, archive.Code)
				}
			case archive.Code == http.StatusOK:
				if project.ArchivedAt == nil || (work.Code != http.StatusConflict &&
					(scenario != "keyed_dispatch" || work.Code != http.StatusForbidden)) {
					t.Fatalf("archive did not reject new work: HTTP %d / %d", archive.Code, work.Code)
				}
			default:
				t.Fatalf("no valid serialized outcome: archive=%d %s work=%d %s", archive.Code, archive.Body, work.Code, work.Body)
			}
			if scenario == "keyed_dispatch" {
				receipt, err := first.RunForDispatch(archiveHTTPProject, "archive-http-dispatch", "")
				if work.Code == accepted {
					if err != nil || receipt.ID == "" || domain.TerminalRunStatus(receipt.Status) {
						t.Fatalf("missing live dispatch receipt: %+v, %v", receipt, err)
					}
				} else if !errors.Is(err, runstore.ErrRunDispatchNotFound) {
					t.Fatalf("rejected work consumed its dispatch key: %v", err)
				}
			} else if job, found := first.ScheduleJob(archiveHTTPJob); !found || job.Enabled != (work.Code == accepted) {
				t.Fatal("the schedule's durable state disagrees with the HTTP result")
			}
		})
	}
}

func TestProjectArchiveHTTPKeepsIssueFirstRunAfterRestore(t *testing.T) {
	first, second, archiver, writer, owner := newProjectArchiveHTTPFixture(t)
	issue := domain.Issue{ID: "archive-http-issue", Title: "First run", ProjectID: archiveHTTPProject,
		WorkflowID: archiveHTTPFlow, AssigneeUserID: owner.ID, Status: "todo"}
	if err := first.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	projectPath := "/api/projects/" + archiveHTTPProject
	dispatchPath := "/api/issues/" + issue.ID + "/dispatch"
	request := map[string]string{"workflowId": archiveHTTPFlow}
	requestJSONAuthed[domain.Project](t, archiver, owner, http.MethodDelete, projectPath, nil, http.StatusOK)
	requestJSONAuthed[map[string]string](t, writer, owner, http.MethodPost, dispatchPath, request, http.StatusConflict)
	stored, found := second.Issue(issue.ID)
	if !found || stored.Status != issue.Status || stored.LatestTaskID != "" || first.IssueHasTaskForWorkflow(issue.ID, archiveHTTPFlow) {
		t.Fatal("rejecting new work on the archived project consumed the original first run")
	}
	requestJSONAuthed[domain.Project](t, archiver, owner, http.MethodPost, projectPath+"/restore", nil, http.StatusOK)
	task := requestJSONAuthed[domain.Task](t, writer, owner, http.MethodPost, dispatchPath, request, http.StatusCreated)
	if task.ID != primaryTaskID(issue.ID, archiveHTTPFlow) || task.RunID == "" {
		t.Fatalf("restore lost the normal first-run dispatch identity: %+v", task)
	}
	requestJSONAuthed[map[string]string](t, archiver, owner, http.MethodDelete, projectPath, nil, http.StatusConflict)
}

func newProjectArchiveHTTPFixture(t *testing.T) (*repo.Store, *repo.Store, http.Handler, http.Handler, domain.User) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-project-archive-sql-fixture")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	_, err := executionstorage.MigrateSQLite(t.Context(), path)
	must(err)
	open := func() *repo.Store {
		t.Helper()
		store, err := repo.OpenSQLite(t.Context(), path)
		must(err)
		t.Cleanup(store.Close)
		return store
	}
	first, second := open(), open()
	owner := domain.User{ID: 9461, StaffID: 9461, LoginName: "archive-http-owner"}
	must(first.PutUser(owner))
	must(first.PutProject(domain.Project{ID: archiveHTTPProject, Name: "Archive HTTP project", OwnerID: owner.ID}))
	const sandboxID = "archive-http-shell"
	must(first.PutSandbox(domain.SandboxProfile{ID: sandboxID, Name: "Fixture shell", ProjectID: archiveHTTPProject, Driver: domain.SandboxDriverNative}))
	must(first.PutWorkflow(domain.WorkflowDefinition{
		ID: archiveHTTPFlow, Name: "Fixture LOOP", ProjectID: archiveHTTPProject, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", Script: "printf fixture", MaxAttempts: 1}},
	}))
	must(first.PutRunner(domain.Runner{ID: archiveHTTPRunner, OwnerUserID: owner.ID, Status: domain.RunnerStatusOnline,
		RunnerVersion: "99.0.0", NativeSandboxAvailable: true, OS: "darwin"}))
	must(first.SetRunnerSharedProjects(archiveHTTPRunner, owner.ID, []string{archiveHTTPProject}))
	must(first.PutScheduleJob(domain.ScheduleJob{ID: archiveHTTPJob, Name: "Fixture schedule",
		ProjectID: archiveHTTPProject, WorkflowID: archiveHTTPFlow, Cron: "0 9 * * *"}))
	router := func(instance string, store *repo.Store) http.Handler {
		t.Helper()
		service := engine.New(store, runtime.NewManager(t.TempDir()))
		service.ConfigureExecution(instance, instance, 30*time.Second, false)
		h, background := NewWithNotificationsAndBackground(t.Context(), store, service, nil, "", "", notification.New(store), BackgroundOptions{})
		t.Cleanup(background.Stop)
		return h
	}
	return first, second, router("archiver", first), router("writer", second), owner
}
