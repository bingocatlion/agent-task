// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestKnowledgeWriteApprovalUsesSelectedGeneration(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	gateway := &agentToolGateway{deps: &deps{generationStore: store.AssistantRepo}}
	for _, login := range []string{"knowledge-owner", "knowledge-actor"} {
		if err := store.PutUser(domain.User{LoginName: login}); err != nil {
			t.Fatal(err)
		}
	}
	ownerUser, _ := store.UserByLoginName("knowledge-owner")
	actorUser, _ := store.UserByLoginName("knowledge-actor")
	owner, actor := ownerUser.ID, actorUser.ID
	const tool = "knowledge_update_page"
	for _, decision := range []string{"allow", "deny", "cancel"} {
		t.Run(decision, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			turn := domain.AssistantGeneration{
				ID: "turn-" + decision, SessionID: "conversation-" + decision, UserID: owner, ActorID: actor, Status: "running",
			}
			if err := store.BeginAssistantGeneration(turn); err != nil {
				t.Fatal(err)
			}
			s := &AgentToolSession{
				Token: "fixture-" + decision, Mode: AgentToolAssistant, UserID: actor,
				ChatOwnerID: owner, ChatSessionID: turn.SessionID,
				ctx: context.WithValue(ctx, assistantControlScopeKey{}, assistantControlScope{GenerationID: turn.ID}),
			}
			var approvalID string
			s.Notify = func(event string, payload any) {
				fields, ok := payload.(map[string]string)
				if event != "native_approval" || !ok || fields["id"] == "" || approvalID != "" {
					t.Fatalf("unexpected approval notification %q", event)
				}
				approvalID = fields["id"]
				pending := store.PendingNativeApprovals(owner, turn.SessionID)
				if len(pending) != 1 || pending[0].ID != approvalID || pending[0].Tool != tool ||
					pending[0].ActorID != actor || pending[0].GenerationID != turn.ID ||
					string(pending[0].Input) != `{"page":"fixture"}` {
					t.Fatalf("approval did not bind the exact command to the selected generation: %+v", pending)
				}
				if decision == "cancel" {
					cancel()
					return
				}
				if err := store.DecideNativeApproval(owner, actor, turn.SessionID, approvalID, decision); err != nil {
					t.Fatal(err)
				}
			}
			reason, allowed := gateway.approveKnowledgeWrite(ctx, s, tool, json.RawMessage(`{ "page": "fixture" }`))
			if approvalID == "" || allowed != (decision == "allow") {
				t.Fatalf("unexpected verdict for %s: allowed=%v reason=%q id=%q", decision, allowed, reason, approvalID)
			}
			if decision == "deny" && !strings.Contains(reason, "用户拒绝") ||
				decision == "cancel" && !strings.Contains(reason, "会话已取消") {
				t.Fatalf("unexpected explanation for %s: %q", decision, reason)
			}
			approval, found := store.NativeApproval(owner, turn.SessionID, approvalID)
			want := decision
			if want == "cancel" {
				want = "deny"
			}
			if !found || approval.Decision != want {
				t.Fatalf("selected store recorded %+v, want %s", approval, want)
			}
		})
	}
}

func TestKnowledgeWriteApprovalRejectsEndedGenerationInAutomaticModes(t *testing.T) {
	legacy, actor := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	gateway := &agentToolGateway{deps: &deps{repo: legacy.repo, generationStore: selected.AssistantRepo}}
	const tool = "knowledge_update_page"
	for _, assisted := range []bool{false, true} {
		sessionID := "knowledge-auto"
		if assisted {
			sessionID = "knowledge-assisted"
		}
		turn := domain.AssistantGeneration{ID: sessionID + "-turn", SessionID: sessionID, UserID: actor.ID, ActorID: actor.ID, Status: "running"}
		for _, store := range []*repo.Store{legacy.repo, selected} {
			if err := store.BeginAssistantGeneration(turn); err != nil {
				t.Fatal(err)
			}
		}
		ctx := t.Context()
		s := &AgentToolSession{
			UserID: actor.ID, ChatOwnerID: actor.ID, ChatSessionID: sessionID,
			ExecMode: assistantExecMode{AutoWrite: true, ReviewWrites: assisted},
			ctx:      context.WithValue(ctx, assistantControlScopeKey{}, assistantControlScope{GenerationID: turn.ID}),
		}
		cancelSelected := func() {
			t.Helper()
			if err := selected.CancelAssistantGeneration(actor.ID, sessionID, turn.ID); err != nil {
				t.Fatal(err)
			}
		}
		if assisted {
			s.approvalReviewer = func(context.Context, string, string, map[string]any) assistantApprovalReview {
				cancelSelected()
				return assistantApprovalReview{Outcome: "allow"}
			}
		} else {
			if reason, ok := gateway.approveKnowledgeWrite(ctx, s, tool, nil); !ok {
				t.Fatalf("active automatic turn cannot write: %s", reason)
			}
			cancelSelected()
		}
		if reason, ok := gateway.approveKnowledgeWrite(ctx, s, tool, nil); ok || !strings.Contains(reason, "操作未执行") {
			t.Fatalf("ended selected turn was allowed: assisted=%v reason=%q", assisted, reason)
		}
		old, found := legacy.repo.PeekAssistantGeneration(actor.ID, sessionID)
		if !found || old.CancelRequested {
			t.Fatal("fixture unexpectedly changed the legacy generation")
		}
	}
}
