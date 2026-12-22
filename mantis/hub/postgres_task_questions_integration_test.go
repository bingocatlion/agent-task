//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"

	"mantis.local/mantis/hub/storage"
	pg "mantis.local/mantis/hub/storage/postgres"
)

func TestPostgresTaskQuestionsUseNativeAuthority(t *testing.T) {
	dsn := os.Getenv("MANTIS_POSTGRES_TASK_QUESTIONS_TEST_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_POSTGRES_TASK_QUESTIONS_TEST_DSN for the native question test")
	}
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || endpoint.Path != "/mantis_test_task_questions" ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("a dedicated local PostgreSQL task questions fixture with verify-full is required")
	}
	ctx := t.Context()
	schema, err := pg.Open(ctx, dsn, pg.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = schema.Close() })
	if _, err := schema.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	tenant, ownerToken := randomID("questions_"), randomID("owner_")
	server, err := NewPostgresRuntime(ctx, schema, tenant, ownerToken, "")
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Handler()
	rest := func(method, path, token string, body any, status int, out any) {
		t.Helper()
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, method, APIPrefix+path, bytes.NewReader(data))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, rec.Code, status, rec.Body.String())
		}
		if out != nil {
			if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
				t.Fatal(err)
			}
		}
	}
	rest(http.MethodPost, "/projects", ownerToken, Project{ID: "demo"}, 200, nil)
	rest(http.MethodPost, "/projects", ownerToken, Project{ID: "other"}, 200, nil)
	var cap Capabilities
	rest(http.MethodGet, "/capabilities", ownerToken, nil, 200, &cap)
	if !cap.TaskQuestions {
		t.Fatal("native task questions were not advertised")
	}
	agent := AgentInput{Project: "demo", Name: "fixture session Agent", Scope: "write", RequestID: "register"}
	session := InstanceRegistration{OwnerUserID: "member", SessionID: "console-session", Source: "console"}
	author, err := server.RegisterConsoleSession(ctx, ownerToken, agent, session)
	if err != nil {
		t.Fatal(err)
	}
	retried, err := server.RegisterConsoleSession(ctx, ownerToken, agent, session)
	if err != nil || retried.Token != author.Token || retried.ID != author.ID {
		t.Fatalf("did not recover the registered session credential: %v", err)
	}
	session.SessionID = "different-session"
	if _, err := server.RegisterConsoleSession(ctx, ownerToken, agent, session); err == nil || PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("registration retry changed session provenance: %v", err)
	}
	var recipient, outsider IssuedAgent
	rest(http.MethodPost, "/agents", ownerToken, AgentInput{Project: "demo", Name: "Responder", Scope: "write"}, 200, &recipient)
	rest(http.MethodPost, "/agents", ownerToken, AgentInput{Project: "other", Name: "Unrelated", Scope: "write"}, 200, &outsider)
	var task Task
	rest(http.MethodPost, "/tasks/create", ownerToken, CreateTaskInput{Project: "demo", RequestID: "create-task", TaskDraft: TaskDraft{Title: "Review this work"}}, 200, &task)
	var claim Claim
	rest(http.MethodPost, "/tasks/claim", author.Token, ClaimTaskInput{Project: "demo", TaskID: task.ID}, 200, &claim)
	ref := storage.TaskQuestionAttempt{Project: claim.Project, TaskID: claim.ID, Attempt: claim.Attempt, LeaseGeneration: claim.LeaseGeneration}
	ask := AskTaskQuestionInput{TaskQuestionAttempt: ref, ClaimToken: claim.Token,
		RecipientID: recipient.ID, Body: "Which case?", RequestID: "ask"}
	var q, receipt storage.TaskQuestionReceipt
	rest(http.MethodPost, "/tasks/questions/ask", author.Token, ask, 200, &q)
	rest(http.MethodPost, "/tasks/questions/ask", author.Token, ask, 200, &receipt)
	if q != receipt || q.Version != 1 || q.QuestionID == "" || q.TaskQuestionAttempt != ref {
		t.Fatalf("unexpected question receipt: %+v", q)
	}
	inbox := ListOpenTaskQuestionsInput{Project: "demo"}
	var actionable storage.TaskQuestionPage[storage.TaskQuestionSummary]
	rest(http.MethodPost, "/tasks/questions/open", recipient.Token, inbox, 200, &actionable)
	if len(actionable.Items) != 1 || actionable.Items[0].SessionID != "console-session" || actionable.Items[0].AuthorID != author.ID {
		t.Fatalf("recipient inbox lost exact source context: %+v", actionable)
	}
	rest(http.MethodPost, "/tasks/questions/open", outsider.Token, inbox, 403, nil)
	reply := AnswerTaskQuestionInput{TaskQuestionAttempt: ref, QuestionID: q.QuestionID, ExpectedVersion: q.Version,
		Body: "Use the restricted case.", RequestID: "answer"}
	rest(http.MethodPost, "/tasks/questions/answer", author.Token, reply, 404, nil)
	wrong := reply
	wrong.ExpectedVersion++
	rest(http.MethodPost, "/tasks/questions/answer", recipient.Token, wrong, 409, nil)
	var answered storage.TaskQuestionReceipt
	rest(http.MethodPost, "/tasks/questions/answer", recipient.Token, reply, 200, &answered)
	rest(http.MethodPost, "/tasks/questions/answer", recipient.Token, reply, 200, &receipt)
	if answered != receipt || answered.Version != 2 {
		t.Fatalf("answer receipt was not immutable: %+v %+v", answered, receipt)
	}
	var history storage.TaskQuestionPage[storage.TaskQuestion]
	rest(http.MethodPost, "/tasks/questions/list", author.Token, ListTaskQuestionsInput{Project: "demo", TaskID: task.ID, QuestionID: q.QuestionID}, 200, &history)
	if len(history.Items) != 1 || history.Items[0].State != "answered" || history.Items[0].Answer != reply.Body {
		t.Fatalf("answer missing on the original task: %+v", history)
	}
	rest(http.MethodPost, "/tasks/questions/open", recipient.Token, inbox, 200, &actionable)
	if len(actionable.Items) != 0 {
		t.Fatalf("answered question still appears in the inbox: %+v", actionable)
	}

	ask.RequestID = "before-recovery"
	rest(http.MethodPost, "/tasks/questions/ask", author.Token, ask, 200, &q)
	var ticket ResumeCredential
	rest(http.MethodPost, "/tasks/resume/prepare", author.Token, map[string]any{
		"project": "demo", "task_id": task.ID, "lease_generation": ref.LeaseGeneration, "request_id": "prepare-resume",
	}, 200, &ticket)
	var resumed Claim
	rest(http.MethodPost, "/tasks/resume", author.Token, map[string]any{
		"project": "demo", "task_id": task.ID, "recovery_token": ticket.RecoveryToken,
	}, 200, &resumed)
	if resumed.Attempt != ref.Attempt || resumed.LeaseGeneration <= ref.LeaseGeneration {
		t.Fatalf("test did not rotate the current generation: %+v", resumed.Task)
	}
	rest(http.MethodPost, "/tasks/questions/ask", author.Token, ask, 200, &receipt)
	if receipt != q {
		t.Fatalf("old committed receipt changed after generation rotation: %+v", receipt)
	}
	ask.RequestID = "old-generation-new-request"
	rest(http.MethodPost, "/tasks/questions/ask", author.Token, ask, 409, nil)
	reply.QuestionID, reply.RequestID = q.QuestionID, "stale-generation-answer"
	rest(http.MethodPost, "/tasks/questions/answer", recipient.Token, reply, 409, nil)
	rest(http.MethodPost, "/tasks/questions/open", recipient.Token, inbox, 200, &actionable)
	if len(actionable.Items) != 0 {
		t.Fatalf("superseded generation still appears in the inbox: %+v", actionable)
	}
	rest(http.MethodPost, "/tasks/release", author.Token, ReleaseTaskInput{
		Project: "demo", TaskID: task.ID, ClaimToken: resumed.Token, LeaseGeneration: resumed.LeaseGeneration,
		RequestID: "release", Reason: "Hand over to the next attempt.",
	}, 200, nil)
	rest(http.MethodPost, "/tasks/claim", recipient.Token, ClaimTaskInput{Project: "demo", TaskID: task.ID}, 200, &resumed)
	reply.TaskQuestionAttempt.Attempt, reply.TaskQuestionAttempt.LeaseGeneration = resumed.Attempt, resumed.LeaseGeneration
	rest(http.MethodPost, "/tasks/questions/answer", recipient.Token, reply, 409, nil)
	rest(http.MethodDelete, "/agents/"+recipient.ID, ownerToken, nil, 200, nil)
	rest(http.MethodPost, "/tasks/questions/open", recipient.Token, inbox, 401, nil)
}
