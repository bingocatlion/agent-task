// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestIssueDispatchReservationRecoveryHTTPRelinksCommittedRun(t *testing.T) {
	first, second, left, right, owner := newProjectArchiveHTTPFixture(t)
	maintainer := domain.User{ID: 9462, StaffID: 9462, LoginName: "dispatch-recovery-maintainer"}
	admin := domain.User{ID: 9463, StaffID: 9463, LoginName: "dispatch-recovery-admin", PlatformRole: domain.PlatformRoleAdmin}
	project, found := first.Project(archiveHTTPProject)
	if !found {
		t.Fatal("missing fixture project")
	}
	project.Members = []domain.ProjectMember{{UserID: maintainer.ID, Role: domain.ProjectRoleMaintainer}}
	for _, err := range []error{first.PutUser(maintainer), first.PutUser(admin), first.PutProject(project)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	issue, reservation, original := reserveIssueDispatchForRecovery(t, first, owner)
	if err := first.PutRun(original); err != nil {
		t.Fatal(err)
	}
	runBefore, found := first.Run(original.ID)
	if !found {
		t.Fatal("missing committed Run")
	}
	issueBefore, found := first.Issue(issue.ID)
	if !found {
		t.Fatal("missing committed Issue")
	}
	path := issueDispatchRecoveryPath(reservation)
	projectPath := "/api/projects/" + archiveHTTPProject
	blocked := requestJSONAuthed[map[string]string](t, left, owner, http.MethodDelete, projectPath, nil, http.StatusConflict)
	if !strings.Contains(blocked["error"], "未完成派发") {
		t.Fatalf("archive did not report the unlinked reservation: %q", blocked["error"])
	}
	requestJSONAuthed[map[string]string](t, left, maintainer, http.MethodPost, path, nil, http.StatusForbidden)
	requestJSONAuthed[map[string]string](t, right, owner, http.MethodGet, path, nil, http.StatusMethodNotAllowed)
	t.Run("anonymous_with_optional_auth", func(t *testing.T) {
		t.Setenv("AGENTFLOW_AUTH_REQUIRED", "false")
		t.Setenv("AGENTFLOW_PREVIEW_LOCAL_LOGIN", "1")
		t.Setenv("AGENTFLOW_LOCAL_LOGIN_USER", owner.LoginName)
		response := httptest.NewRecorder()
		left.ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, nil))
		if response.Code != http.StatusUnauthorized {
			t.Fatalf("anonymous recovery: HTTP %d %s", response.Code, response.Body)
		}
	})
	if task, found := second.Task(reservation.ID); !found || task.RunID != "" || task.Status != "queued" {
		t.Fatalf("rejected requests changed the Task: %+v", task)
	}

	start := make(chan struct{})
	responses := make(chan *httptest.ResponseRecorder, 2)
	post := func(handler http.Handler, request *http.Request) {
		<-start
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, request)
		responses <- reply
	}
	go post(left, authedRequest(t, httptest.NewRequest(http.MethodPost, path, nil), owner))
	go post(right, authedRequest(t, httptest.NewRequest(http.MethodPost, path, nil), admin))
	close(start)
	for range 2 {
		reply := <-responses
		if reply.Code != http.StatusOK {
			t.Fatalf("concurrent recovery: HTTP %d %s", reply.Code, reply.Body)
		}
		var recovered domain.Task
		if err := json.Unmarshal(reply.Body.Bytes(), &recovered); err != nil {
			t.Fatal(err)
		}
		if recovered.ID != reservation.ID || recovered.RunID != original.ID || recovered.Status != "completed" ||
			recovered.DispatchMode != reservation.DispatchMode || recovered.TriggerOrigin != reservation.TriggerOrigin ||
			!recovered.CreatedAt.Equal(reservation.CreatedAt) {
			t.Fatalf("recovery returned a different dispatch: %+v", recovered)
		}
		if recovered.Repository.CloneURL != "https://example.test/recovery.git" ||
			recovered.Repository.WebURL != "https://example.test/recovery" {
			t.Fatal("the recovery response did not redact repository URL credentials")
		}
	}
	recovered, found := first.Task(reservation.ID)
	if !found || recovered.RunID != original.ID || recovered.Status != "completed" {
		t.Fatalf("the second database connection could not read the linked Task: %+v", recovered)
	}
	replayed := requestJSONAuthed[domain.Task](t, right, owner, http.MethodPost, path, nil, http.StatusOK)
	if replayed.RunID != recovered.RunID || !replayed.UpdatedAt.Equal(recovered.UpdatedAt) {
		t.Fatalf("replaying the recovery changed its receipt: %+v", replayed)
	}
	requestJSONAuthed[map[string]string](t, left, owner, http.MethodPost, "/api/issues/"+issue.ID+"/dispatch", nil, http.StatusConflict)
	if run, found := second.Run(original.ID); !found || !reflect.DeepEqual(runBefore, run) {
		t.Fatalf("recovery changed the original Run: %+v", run)
	}
	if saved, found := second.Issue(issue.ID); !found || !reflect.DeepEqual(issueBefore, saved) {
		t.Fatalf("recovery changed the Issue: %+v", saved)
	}
	runs, err := second.RunSummariesFor(domain.AnalyticsFilter{}, issue.ID)
	if err != nil || len(runs) != 1 || runs[0].ID != original.ID {
		t.Fatalf("recovery created unexpected Runs: %+v, %v", runs, err)
	}
	archived := requestJSONAuthed[domain.Project](t, right, owner, http.MethodDelete, projectPath, nil, http.StatusOK)
	if archived.ArchivedAt == nil {
		t.Fatal("the terminal Run's recovered reservation still blocked archive")
	}
}

func TestIssueDispatchReservationRecoveryHTTPRejectsMissingOrAmbiguousRun(t *testing.T) {
	first, second, left, right, owner := newProjectArchiveHTTPFixture(t)
	_, task, original := reserveIssueDispatchForRecovery(t, first, owner)
	path := issueDispatchRecoveryPath(task)
	stillReserved := func() {
		t.Helper()
		stored, found := second.Task(task.ID)
		if !found || stored.RunID != "" || stored.Status != "queued" || !stored.UpdatedAt.Equal(task.UpdatedAt) {
			t.Fatalf("conflict changed the original reservation: %+v", stored)
		}
	}
	requestJSONAuthed[map[string]string](t, left, owner, http.MethodPost, path, nil, http.StatusConflict)
	stillReserved()
	if err := first.PutRun(original); err != nil {
		t.Fatal(err)
	}
	original.ID += "-duplicate"
	if err := first.PutRun(original); err != nil {
		t.Fatal(err)
	}
	requestJSONAuthed[map[string]string](t, right, owner, http.MethodPost, path, nil, http.StatusConflict)
	stillReserved()
	requestJSONAuthed[map[string]string](t, left, owner, http.MethodDelete, "/api/projects/"+archiveHTTPProject, nil, http.StatusConflict)
}

func TestIssueDispatchReservationRecoveryHTTPRejectsMixedStorage(t *testing.T) {
	first, second, _, _, owner := newProjectArchiveHTTPFixture(t)
	_, task, original := reserveIssueDispatchForRecovery(t, first, owner)
	if err := first.PutRun(original); err != nil {
		t.Fatal(err)
	}
	for name, storage := range map[string]ExecutionHTTPStorage{
		"projects": {Projects: second.ProjectsRepo},
		"issues":   {Issues: second.IssuesRepo},
		"runs":     {Runs: second.RunsRepo},
		"accounts": {Accounts: second.UsersRepo},
	} {
		t.Run(name, func(t *testing.T) {
			service := engine.New(first, runtime.NewManager(t.TempDir()))
			router, background := NewWithNotificationsAndBackground(t.Context(), first, service, nil, "", "", notification.New(first),
				BackgroundOptions{ExecutionStorage: storage})
			t.Cleanup(background.Stop)
			requestJSONAuthed[map[string]string](t, router, owner, http.MethodPost, issueDispatchRecoveryPath(task), nil, http.StatusNotImplemented)
			if saved, found := second.Task(task.ID); !found || saved.RunID != "" || saved.Status != "queued" {
				t.Fatalf("mixed storage changed the reservation: %+v", saved)
			}
		})
	}
}

func reserveIssueDispatchForRecovery(t *testing.T, store *repo.Store, owner domain.User) (domain.Issue, domain.Task, domain.Run) {
	t.Helper()
	issue := domain.Issue{ID: "dispatch-recovery-issue", Title: "Dispatch recovery", ProjectID: archiveHTTPProject,
		WorkflowID: archiveHTTPFlow, AssigneeUserID: owner.ID, Status: "todo"}
	if err := store.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	repository := domain.RepositoryContext{CloneURL: "https://name:secret@example.test/recovery.git", WebURL: "https://name:secret@example.test/recovery"}
	task, created, err := store.ReserveIssueDispatchForProject(domain.Task{
		ID: primaryTaskID(issue.ID, issue.WorkflowID), IssueID: issue.ID, WorkflowID: issue.WorkflowID,
		Status: "queued", DispatchMode: "primary", TriggerOrigin: "manual", Repository: repository,
	}, issue.ProjectID)
	if err != nil || !created {
		t.Fatalf("reserve Issue dispatch: %+v, %v", task, err)
	}
	issue.LatestTaskID, issue.Status = task.ID, "in_progress"
	if err := store.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	run := domain.Run{ID: "dispatch-recovery-original-run", WorkflowID: issue.WorkflowID, Status: "succeeded", Repository: repository,
		ExecutionContext: domain.TelemetryContext{ProjectID: issue.ProjectID, IssueID: issue.ID, TaskID: task.ID}}
	return issue, task, run
}

func issueDispatchRecoveryPath(task domain.Task) string {
	return "/api/issues/" + task.IssueID + "/tasks/" + task.ID + "/recover-dispatch"
}
