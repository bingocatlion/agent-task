// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
)

func TestIssueDispatchAbandonHTTPReclaimsTheSamePrimaryTask(t *testing.T) {
	first, second, left, right, owner := newProjectArchiveHTTPFixture(t)
	issue, task, _ := reserveIssueDispatchForRecovery(t, first, owner)
	path := "/api/issues/" + issue.ID + "/tasks/" + task.ID + "/abandon-dispatch"
	projectPath := "/api/projects/" + archiveHTTPProject
	dispatchPath := "/api/issues/" + issue.ID + "/dispatch"
	body := map[string]any{"expectedGeneration": 0, "reason": "Legacy writer retired before creating a Run", "legacyWritersDrained": true}

	requestJSONAuthed[map[string]string](t, left, owner, http.MethodDelete, projectPath, nil, http.StatusConflict)
	requestJSONAuthed[map[string]string](t, left, owner, http.MethodPost, path,
		map[string]any{"reason": "Missing generation"}, http.StatusBadRequest)
	requestJSONAuthed[map[string]string](t, left, owner, http.MethodPost, path,
		map[string]any{"expectedGeneration": 0, "reason": "Drain not confirmed"}, http.StatusConflict)

	receipt := requestJSONAuthed[issuestore.DispatchReservationAbandonReceipt](t, left, owner, http.MethodPost, path, body, http.StatusOK)
	if receipt.TaskID != task.ID || receipt.IssueID != issue.ID || receipt.ProjectID != archiveHTTPProject ||
		receipt.Generation != 0 || receipt.ActorID != owner.ID || receipt.AbandonedAt.IsZero() {
		t.Fatalf("release did not return the historical attempt: %+v", receipt)
	}
	replay := requestJSONAuthed[issuestore.DispatchReservationAbandonReceipt](t, right, owner, http.MethodPost, path, body, http.StatusOK)
	if replay.TaskID != receipt.TaskID || !replay.AbandonedAt.Equal(receipt.AbandonedAt) {
		t.Fatalf("second replica changed the release receipt: %+v", replay)
	}

	requestJSONAuthed[domain.Project](t, right, owner, http.MethodDelete, projectPath, nil, http.StatusOK)
	requestJSONAuthed[map[string]string](t, left, owner, http.MethodPost, dispatchPath,
		map[string]string{"workflowId": issue.WorkflowID}, http.StatusConflict)
	requestJSONAuthed[domain.Project](t, left, owner, http.MethodPost, projectPath+"/restore", nil, http.StatusOK)
	start := make(chan struct{})
	responses := make(chan *httptest.ResponseRecorder, 2)
	for _, server := range []http.Handler{left, right} {
		req := authedRequest(t, httptest.NewRequest(http.MethodPost, dispatchPath,
			strings.NewReader(`{"workflowId":"`+issue.WorkflowID+`"}`)), owner)
		req.Header.Set("Content-Type", "application/json")
		go func() {
			<-start
			response := httptest.NewRecorder()
			server.ServeHTTP(response, req)
			responses <- response
		}()
	}
	close(start)
	var taskAgain domain.Task
	created, conflicts := 0, 0
	for range 2 {
		response := <-responses
		switch response.Code {
		case http.StatusCreated:
			created++
			if err := json.Unmarshal(response.Body.Bytes(), &taskAgain); err != nil {
				t.Fatal(err)
			}
		case http.StatusConflict:
			conflicts++
		default:
			t.Fatalf("unexpected dispatch response %d: %s", response.Code, response.Body)
		}
	}
	if created != 1 || conflicts != 1 {
		t.Fatalf("expected one admitted Run, got %d created and %d conflicts", created, conflicts)
	}
	if taskAgain.ID != task.ID || taskAgain.RunID == "" || taskAgain.DispatchGeneration <= receipt.Generation ||
		!taskAgain.CreatedAt.Equal(task.CreatedAt) {
		t.Fatalf("primary dispatch did not reuse the abandoned identity: %+v", taskAgain)
	}
	run, found := first.Run(taskAgain.RunID)
	if !found || run.ExecutionContext.TaskID != task.ID || run.ExecutionContext.IssueID != issue.ID {
		t.Fatalf("the other replica could not read the new Run association: %+v", run)
	}
	stored, found := second.Issue(issue.ID)
	if !found || stored.LatestTaskID != task.ID {
		t.Fatalf("the new run did not preserve the Issue's Task association: %+v", stored)
	}
	past := requestJSONAuthed[issuestore.DispatchReservationAbandonReceipt](t, left, owner, http.MethodPost, path, body, http.StatusOK)
	if !past.AbandonedAt.Equal(receipt.AbandonedAt) {
		t.Fatalf("replaying an earlier generation changed the receipt: %+v", past)
	}
	if current, found := first.Task(task.ID); !found || current.RunID != taskAgain.RunID {
		t.Fatalf("replaying the release changed the admitted generation: %+v", current)
	}
}

func TestIssueDispatchAbandonHTTPRejectsACommittedRunAndNonOwners(t *testing.T) {
	first, second, left, right, owner := newProjectArchiveHTTPFixture(t)
	writer := domain.User{ID: 9462, StaffID: 9462, LoginName: "dispatch-abandon-maintainer"}
	project, found := first.Project(archiveHTTPProject)
	if !found {
		t.Fatal("missing fixture project")
	}
	project.Members = []domain.ProjectMember{{UserID: writer.ID, Role: domain.ProjectRoleMaintainer}}
	if err := first.PutUser(writer); err != nil {
		t.Fatal(err)
	}
	if err := first.PutProject(project); err != nil {
		t.Fatal(err)
	}
	issue, task, run := reserveIssueDispatchForRecovery(t, first, owner)
	if err := first.PutRun(run); err != nil {
		t.Fatal(err)
	}
	path := "/api/issues/" + issue.ID + "/tasks/" + task.ID + "/abandon-dispatch"
	body := map[string]any{"expectedGeneration": 0, "reason": "Retire old reservation", "legacyWritersDrained": true}
	requestJSONAuthed[map[string]string](t, left, writer, http.MethodPost, path, body, http.StatusForbidden)
	requestJSONAuthed[map[string]string](t, right, owner, http.MethodPost, path, body, http.StatusConflict)
	if stored, found := second.Task(task.ID); !found || stored.RunID != "" || stored.Status != "queued" {
		t.Fatalf("the rejected action changed the original reservation: %+v", stored)
	}
	linked := requestJSONAuthed[domain.Task](t, right, owner, http.MethodPost, issueDispatchRecoveryPath(task), nil, http.StatusOK)
	if linked.RunID != run.ID || linked.ID != task.ID {
		t.Fatalf("the original Run could not be recovered after rejection: %+v", linked)
	}
}
