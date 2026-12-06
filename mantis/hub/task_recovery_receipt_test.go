// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestPrepareResume_RecoversCurrentTicketAfterCommittedDisconnect(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "recovery-issuance"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateTasks(ctx, owner, CreateTasksInput{Project: project, RequestID: "task",
		Tasks: []BatchTaskDraft{{Ref: "a", TaskDraft: TaskDraft{Title: "Keep the same recovery ticket"}}}}); err != nil {
		t.Fatal(err)
	}
	worker, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := writer.ClaimNext(ctx, worker.Actor, ClaimInput{Project: project, RequestID: "claim"})
	if err != nil || lease == nil {
		t.Fatalf("claim: %v", err)
	}
	in := struct {
		PrepareResumeInput
		Request string `json:"request_id"`
	}{PrepareResumeInput{Project: project, TaskID: lease.ID, LeaseGeneration: lease.LeaseGeneration}, "issue-first"}
	post := func(reqCtx context.Context, store *Store, want int, code string) string {
		t.Helper()
		handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequestWithContext(reqCtx, http.MethodPost, APIPrefix+"/tasks/resume/prepare", bytes.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+worker.Token)
		request.Header.Set("Content-Type", "application/json")
		response := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(response, request)
		if response.Code != want || want == 0 && response.Body.Len() != 0 || !strings.Contains(response.Body.String(), code) {
			t.Fatalf("expected HTTP %d %s, got %d %s", want, code, response.Code, response.Body.String())
		}
		return response.Body.String()
	}

	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	post(interrupted, fail(cancel), 0, "")
	if interrupted.Err() == nil {
		t.Fatal("commit disconnect was not injected")
	}
	var digest string
	if err := peer.db.QueryRowContext(ctx, `SELECT recovery_hash FROM task_lease_recoveries WHERE task_id=?`, lease.ID).Scan(&digest); err != nil {
		t.Fatal(err)
	}
	original := post(ctx, peer, http.StatusOK, `"recovery_token"`)
	var ticket ResumeCredential
	if err := json.Unmarshal([]byte(original), &ticket); err != nil || hash(ticket.RecoveryToken) != digest {
		t.Fatalf("retry did not recover the token committed before disconnect: %v", err)
	}
	if replay := post(ctx, peer, http.StatusOK, `"recovery_token"`); replay != original {
		t.Fatal("retry changed the original token or expiry")
	}
	var saved []byte
	var events int
	if err := peer.db.QueryRowContext(ctx, `SELECT body, (SELECT count(*) FROM events WHERE task_id=? AND kind=?)
		FROM command_receipts WHERE project=? AND principal=? AND kind=? AND request_id=?`,
		lease.ID, storage.TaskRecoveryPreparedEvent, project, worker.ID, storage.TaskRecoveryPreparationKind, in.Request).Scan(&saved, &events); err != nil ||
		bytes.Contains(saved, []byte(ticket.RecoveryToken)) || bytes.Contains(saved, []byte(worker.Token)) || events != 1 {
		t.Fatalf("expected one sealed receipt and one event: events=%d (%v)", events, err)
	}
	in.LeaseGeneration++
	post(ctx, peer, http.StatusConflict, "CONFLICT")
	in.LeaseGeneration--
	in.TaskID = "other-task"
	post(ctx, peer, http.StatusConflict, "CONFLICT")
	in.TaskID = lease.ID
	in.Request = "issue-second"
	second := post(ctx, peer, http.StatusOK, `"recovery_token"`)
	if second == original {
		t.Fatal("new request did not issue a distinct ticket")
	}
	in.Request = "issue-first"
	post(ctx, peer, http.StatusConflict, "LEASE_LOST")
	in.Request = "issue-second"
	if replay := post(ctx, peer, http.StatusOK, `"recovery_token"`); replay != second {
		t.Fatal("retry of a replaced ticket modified the current ticket")
	}
	if err := json.Unmarshal([]byte(second), &ticket); err != nil {
		t.Fatal(err)
	}
	expired := *peer
	expired.now = func() time.Time { return ticket.ExpiresAt.Add(time.Millisecond) }
	post(ctx, &expired, http.StatusConflict, "LEASE_LOST")
	if replay := post(ctx, peer, http.StatusOK, `"recovery_token"`); replay != second {
		t.Fatal("expiry check modified the stored ticket")
	}
}
