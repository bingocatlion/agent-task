package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func postAssistantProviderTurn(t *testing.T, user domain.User, path string, handler func(*gin.Context), req assistantRequest) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	c, rec := workbenchContext(user, http.MethodPost, path, bytes.NewBuffer(body))
	handler(c)
	return rec
}

func TestAssistantTurnRetainsItsProviderAfterDefaultChanges(t *testing.T) {
	t.Setenv(assistantSponsorLoginEnv, "")
	t.Setenv("TMPDIR", t.TempDir())
	h, _ := workbenchFixture(t)
	for _, endpoint := range []struct {
		name string
		path string
		post func(*gin.Context)
	}{
		{"chat", "/api/assistant/chat", h.chat},
		{"generation", "/api/assistant/generations", h.startGeneration},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			login := "provider-default-" + endpoint.name
			if err := h.repo.PutUser(domain.User{
				LoginName: login, ClaudeCodeAPIKey: "fixture-claude",
				ClaudeCodeModels: []domain.CLIModel{{ID: "saved-claude-model"}},
			}); err != nil {
				t.Fatal(err)
			}
			user, ok := h.repo.UserByLoginName(login)
			if !ok {
				t.Fatal("fixture user missing")
			}
			h.generate = func(context.Context, string, domain.User) (string, error) {
				return `{"message":"Provider reply","drafts":[]}`, nil
			}
			turn := func(req assistantRequest, engine, model string, messageCount int) domain.AssistantSession {
				t.Helper()
				rec := postAssistantProviderTurn(t, user, endpoint.path, endpoint.post, req)
				var saved domain.AssistantSession
				if endpoint.name == "generation" {
					if rec.Code != http.StatusAccepted {
						t.Fatalf("start turn: %d %s", rec.Code, rec.Body)
					}
					saved = waitForCompletedGeneration(t, h, user.ID, req.SessionID)
				} else {
					if rec.Code != http.StatusOK {
						t.Fatalf("chat turn: %d %s", rec.Code, rec.Body)
					}
					saved, _ = h.repo.AssistantSession(user.ID, req.SessionID)
				}
				if saved.Executor != engine || saved.Model != model || len(saved.Messages) != messageCount {
					t.Fatalf("saved executor = %q, model = %q, messages = %d", saved.Executor, saved.Model, len(saved.Messages))
				}
				if reply := saved.Messages[messageCount-1]; reply.Role != "assistant" || reply.Model != model {
					t.Fatalf("reply role/model = %q/%q, want assistant/%s", reply.Role, reply.Model, model)
				}
				return saved
			}

			const claude = "claude-code:saved-claude-model"
			req := assistantRequest{SessionID: "provider-continuation-" + endpoint.name, Messages: []assistantMessage{{Role: "user", Content: "First question"}}}
			first := turn(req, "claude-code", claude, 2)
			if _, err := h.repo.UpdateUserCredentials(user.ID, repo.UserCredentialUpdate{
				CodexAPIKey: "fixture-codex", AssistantDefaults: &domain.AssistantDefaults{Executor: "codex", Model: "preferred-codex-model"},
			}); err != nil {
				t.Fatal(err)
			}
			next := append(append([]assistantMessage(nil), first.Messages...), assistantMessage{Role: "user", Content: "Follow-up"})
			req.Messages = next
			req.Model = assistantDefaultModel
			second := turn(req, "claude-code", claude, 4)
			if !reflect.DeepEqual(second.Messages[:2], first.Messages) {
				t.Fatal("continuation rewrote the first turn")
			}

			req.Messages = append(append([]assistantMessage(nil), second.Messages...), assistantMessage{Role: "user", Content: "Attempt to switch"})
			req.Model = "codex:preferred-codex-model"
			rec := postAssistantProviderTurn(t, user, endpoint.path, endpoint.post, req)
			if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "不能中途切换 CLI") {
				t.Fatalf("provider switch: %d %s", rec.Code, rec.Body)
			}
			if saved, ok := h.repo.AssistantSession(user.ID, req.SessionID); !ok || saved.Model != claude ||
				!reflect.DeepEqual(saved.Messages, second.Messages) {
				t.Fatal("refused provider switch changed the conversation")
			}

			turn(assistantRequest{SessionID: "provider-new-default-" + endpoint.name, Messages: []assistantMessage{{Role: "user", Content: "New conversation"}}},
				"codex", "codex:preferred-codex-model", 2)
		})
	}
}

func TestAssistantSharedRunnerRequiresTheMemberProviderCredential(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	h, owner, member, _, _ := sharedWorkbenchFixture(t)
	if _, err := h.repo.UpdateUserCredentials(owner.ID, repo.UserCredentialUpdate{CodexAPIKey: "fixture-owner"}); err != nil {
		t.Fatal(err)
	}
	runner := domain.Runner{
		ID: "provider-shared-runner", OwnerUserID: owner.ID, Status: domain.RunnerStatusOnline,
		RunnerVersion: domain.RunnerVersionCLISettings,
		Runtimes:      []domain.RunnerRuntime{{Provider: "codex", AuthMode: domain.RuntimeAuthLocal}},
	}
	const project = "workbench"
	if err := h.repo.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	if err := h.repo.SetRunnerSharedProjects(runner.ID, owner.ID, []string{project}); err != nil {
		t.Fatal(err)
	}
	target := domain.AssistantExecutionTarget{Pool: domain.ExecutionModeRunner, RunnerID: runner.ID}
	const model = "codex:shared-conversation-model"
	const sessionID = "shared-provider-credential"
	if err := h.repo.PutAssistantSession(owner.ID, domain.AssistantSession{
		ID: sessionID, ProjectID: project, Executor: "codex", Model: model,
		ExecutionTarget: &target, ExecutionTargetLocked: true,
	}); err != nil {
		t.Fatal(err)
	}
	req := assistantRequest{SessionID: sessionID, ProjectID: project, Messages: []assistantMessage{{Role: "user", Content: "Member question"}}}
	h.generate = func(_ context.Context, _ string, actor domain.User) (string, error) {
		if actor.ID != member.ID || actor.CodexAPIKey != "fixture-member" {
			return "", fmt.Errorf("provider invoked without the member's own credential")
		}
		return `{"message":"Member reply","drafts":[]}`, nil
	}
	for _, endpoint := range []struct {
		path string
		post func(*gin.Context)
	}{
		{"/api/assistant/chat", h.chat},
		{"/api/assistant/generations", h.startGeneration},
	} {
		rec := postAssistantProviderTurn(t, member, endpoint.path, endpoint.post, req)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "配置 Codex API Key") {
			t.Fatalf("member without a provider credential on %s: %d %s", endpoint.path, rec.Code, rec.Body)
		}
	}
	if _, ok := h.repo.AssistantGeneration(owner.ID, sessionID); ok {
		t.Fatal("refused turn created a generation")
	}
	saved, ok := h.repo.AssistantSession(owner.ID, sessionID)
	if !ok || saved.Model != model || saved.Execution() != target || len(saved.Messages) != 0 {
		t.Fatal("refused turn changed the shared conversation")
	}
	if _, err := h.repo.UpdateUserCredentials(member.ID, repo.UserCredentialUpdate{CodexAPIKey: "fixture-member"}); err != nil {
		t.Fatal(err)
	}
	rec := postAssistantProviderTurn(t, member, "/api/assistant/chat", h.chat, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("member with own credential: %d %s", rec.Code, rec.Body)
	}
	saved, ok = h.repo.AssistantSession(owner.ID, sessionID)
	if !ok || saved.UserID != owner.ID || saved.Model != model || saved.Execution() != target ||
		len(saved.Messages) != 2 || saved.Messages[0].AuthorID != member.ID || saved.Messages[1].Model != model {
		t.Fatal("authorized turn lost the conversation owner, runner, author, or model")
	}
}
