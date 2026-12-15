package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"github.com/gin-gonic/gin"
)

// A synchronous shared turn has no live stream, but it is just as alive while
// this process runs it: a poll or a session read must not reap it after one
// slow heartbeat, and the sidebar must keep showing it as running.
func TestDirectSharedGenerationIsNotReapedByItsOwnProcess(t *testing.T) {
	h, u := workbenchFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := assistantRequest{ProjectID: "workbench", SessionID: "direct-shared", Messages: []domain.AssistantMessage{{Role: "user", Content: "hi", CreatedAt: time.Now().UTC()}}}
	g, _, finish, err := h.claimDirectSharedGeneration(ctx, req, u.ID, u, "", cancel)
	if err != nil {
		t.Fatal(err)
	}
	if !generationExecutingHere(g.ID) {
		t.Fatal("direct shared turn not registered as executing here")
	}
	if err = h.repo.DB.Exec("UPDATE assistant_generations SET updated_at = ? WHERE session_id = ?", time.Now().Add(-time.Minute).UTC(), "direct-shared").Error; err != nil {
		t.Fatal(err)
	}
	c, rec := workbenchContext(u, "GET", "/api/assistant/sessions/direct-shared/generation", bytes.NewBuffer(nil))
	c.Params = gin.Params{{Key: "id", Value: "direct-shared"}}
	h.generation(c)
	var polled domain.AssistantGeneration
	if err = json.Unmarshal(rec.Body.Bytes(), &polled); err != nil || rec.Code != 200 || polled.Status != "running" {
		t.Fatalf("poll reaped a live direct turn: %d %s", rec.Code, rec.Body)
	}
	if got, ok := h.readGeneration(u.ID, "direct-shared"); !ok || got.Status != "running" {
		t.Fatalf("read reaped a live direct turn: %+v", got)
	}
	c, rec = workbenchContext(u, "GET", "/api/assistant/sessions?projectId=workbench", bytes.NewBuffer(nil))
	h.listSessions(c)
	var list []domain.AssistantSession
	if err = json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	for _, s := range list {
		if s.ID == "direct-shared" && s.GenerationStatus != "running" {
			t.Fatalf("list shows %q for a live direct turn", s.GenerationStatus)
		}
	}
	finish(true)
	if generationExecutingHere(g.ID) {
		t.Fatal("finished direct shared turn still registered")
	}
	if stored, _ := h.repo.PeekAssistantGeneration(u.ID, "direct-shared"); stored.Status != "completed" {
		t.Fatalf("direct shared turn stored %q", stored.Status)
	}
}

func TestDirectSharedGenerationChecksIssueBindingAtAdmission(t *testing.T) {
	h, u := workbenchFixture(t)
	for _, test := range []struct {
		name, savedIssueID, linkedIssueID string
		wantConflict                      bool
	}{
		{name: "bound_conversation", savedIssueID: "issue-current"},
		{name: "linked_by_this_turn", linkedIssueID: "issue-current"},
		{name: "changed_since_snapshot", savedIssueID: "issue-stale", wantConflict: true},
		{name: "linked_by_another_turn", wantConflict: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			const projectID = "workbench"
			if err := h.repo.PutAssistantSession(u.ID, domain.AssistantSession{
				ID: test.name, ProjectID: projectID, IssueID: "issue-current",
			}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			req := assistantRequest{
				SessionID: test.name, ProjectID: projectID, linkedIssueID: test.linkedIssueID,
				Messages: []domain.AssistantMessage{{Role: "user", Content: "Review the requirement."}},
			}
			_, _, finish, err := h.claimDirectSharedGeneration(ctx, req, u.ID, u, test.savedIssueID, cancel)
			if finish != nil {
				defer finish(true)
			}
			if test.wantConflict {
				if err == nil || !strings.Contains(err.Error(), "关联需求已更新") {
					t.Fatalf("stale issue association was not rejected: %v", err)
				}
				if _, ok := h.repo.PeekAssistantGeneration(u.ID, req.SessionID); ok {
					t.Fatal("a turn with a stale issue association claimed the generation slot")
				}
			} else if err != nil {
				t.Fatalf("current issue association was rejected: %v", err)
			}
			saved, ok := h.repo.AssistantSession(u.ID, req.SessionID)
			if !ok || saved.IssueID != "issue-current" {
				t.Fatalf("admission replaced the saved issue association: %+v", saved)
			}
		})
	}
}
