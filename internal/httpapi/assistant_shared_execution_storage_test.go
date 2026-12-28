// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

type assistantHeaderOnlyStore struct {
	runstore.HTTPStore
}

func (s assistantHeaderOnlyStore) RunHeader(id string) (domain.Run, error) {
	return s.HTTPStore.RunWithNodes(id)
}

type assistantIssueOnlyStore struct {
	issuestore.ContentStore
}

func TestSharedConversationUsesSelectedExecutionStorage(t *testing.T) {
	for _, useProjection := range []bool{true, false} {
		name := "selected header readers"
		if useProjection {
			name = "selected relational projection"
		}
		t.Run(name, func(t *testing.T) {
			h, owner := workbenchFixture(t)
			selected, err := repo.OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(selected.Close)
			const project, foreign = "workbench", "other-project"
			const runID, issueID = "assistant-review-run", "assistant-review-issue"
			for _, store := range []*repo.Store{h.repo, selected} {
				for _, id := range []string{project, foreign} {
					if store == h.repo && id == project {
						continue
					}
					if err := store.PutProject(domain.Project{ID: id, Name: id, OwnerID: owner.ID}); err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, seed := range []struct {
				store                  *repo.Store
				project, label, status string
			}{
				{h.repo, foreign, "Legacy", "failed"},
				{selected, project, "Selected", "waiting"},
			} {
				if err := seed.store.PutIssue(domain.Issue{
					ID: issueID, ProjectID: seed.project, Title: seed.label + " issue", Status: "todo",
				}); err != nil {
					t.Fatal(err)
				}
				if err := seed.store.PutRun(domain.Run{
					ID: runID, WorkflowID: "review", Status: seed.status, Input: seed.label + " input",
					ExecutionContext: domain.TelemetryContext{ProjectID: seed.project, IssueID: issueID},
					WorkflowSnapshot: domain.WorkflowDefinition{ID: "review", Name: seed.label + " workflow"},
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.repo.PutRun(domain.Run{ID: "legacy-only", WorkflowID: "review", Status: "waiting",
				ExecutionContext: domain.TelemetryContext{ProjectID: project}}); err != nil {
				t.Fatal(err)
			}

			h.runHTTP, h.runAccess = selected.RunsRepo, selected.RunsRepo
			h.issueStore, h.projectAccess = selected.IssuesRepo, selected.ProjectsRepo
			if !useProjection {
				h.runHTTP = assistantHeaderOnlyStore{selected.RunsRepo}
				h.issueStore = assistantIssueOnlyStore{selected.IssuesRepo}
			}
			open := func(id string, status int) domain.AssistantSession {
				t.Helper()
				c, w := workbenchContext(owner, "GET", "/api/runs/"+id+"/conversation", bytes.NewBuffer(nil))
				c.Params = gin.Params{{Key: "id", Value: id}}
				h.runConversation(c)
				if w.Code != status {
					t.Fatalf("open %s returned %d, want %d: %s", id, w.Code, status, w.Body)
				}
				var session domain.AssistantSession
				if status == http.StatusOK && json.Unmarshal(w.Body.Bytes(), &session) != nil {
					t.Fatalf("invalid shared session: %s", w.Body)
				}
				return session
			}
			session := open(runID, http.StatusOK)
			if session.ID == "" || session.Title != "Selected workflow" || session.IssueID != issueID {
				t.Fatalf("unexpected shared session %+v", session)
			}
			open("legacy-only", http.StatusNotFound)

			view := func(status int) struct {
				IssueID, DisplayTitle, RunStatus string
			} {
				t.Helper()
				c, w := workbenchContext(owner, "GET", "/api/assistant/sessions/"+session.ID, bytes.NewBuffer(nil))
				c.Params = gin.Params{{Key: "id", Value: session.ID}}
				h.session(c)
				if w.Code != status {
					t.Fatalf("view returned %d, want %d: %s", w.Code, status, w.Body)
				}
				var data struct {
					IssueID, DisplayTitle, RunStatus string
				}
				if status == http.StatusOK && json.Unmarshal(w.Body.Bytes(), &data) != nil {
					t.Fatalf("invalid shared session view: %s", w.Body)
				}
				return data
			}
			list := func(id string, want int) []domain.AssistantSession {
				t.Helper()
				c, w := workbenchContext(owner, http.MethodGet, "/api/issues/"+id+"/conversations", bytes.NewBuffer(nil))
				c.Params = gin.Params{{Key: "id", Value: id}}
				h.issueConversations(c)
				var items []domain.AssistantSession
				if w.Code != want || want == http.StatusOK && json.Unmarshal(w.Body.Bytes(), &items) != nil {
					t.Fatalf("invalid session list %d: %s", w.Code, w.Body)
				}
				return items
			}
			got := view(http.StatusOK)
			if got.IssueID != issueID || !strings.Contains(got.DisplayTitle, "Selected issue") || got.RunStatus != "waiting" {
				t.Fatalf("view did not use the selected run and issue: %+v", got)
			}
			if err := h.repo.PutAssistantSession(owner.ID, domain.AssistantSession{
				ID: "legacy-linked-chat", ProjectID: foreign, IssueID: issueID,
			}); err != nil {
				t.Fatal(err)
			}
			if err := h.repo.PutIssue(domain.Issue{ID: "legacy-only-issue", ProjectID: project, Title: "Legacy only", Status: "todo"}); err != nil {
				t.Fatal(err)
			}
			list("legacy-only-issue", http.StatusNotFound)
			if items := list(issueID, http.StatusOK); len(items) != 1 || items[0].ID != session.ID || items[0].IssueID != issueID {
				t.Fatalf("selected issue filter did not return its shared session: %+v", items)
			}
			if _, err := selected.PatchIssue(issueID, func(issue *domain.Issue) error {
				issue.ProjectID = foreign
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			got = view(http.StatusOK)
			if got.IssueID != "" || got.DisplayTitle != "Selected input" {
				t.Fatalf("moved issue leaked into the session: %+v", got)
			}
			if items := list(issueID, http.StatusOK); len(items) != 1 || items[0].ID != "legacy-linked-chat" {
				t.Fatalf("moved issue still exposed the former session: %+v", items)
			}
			// Simulate a new execution-store snapshot. PutRun preserves the
			// original project of an existing run and cannot create this fixture.
			contextJSON, err := json.Marshal(domain.TelemetryContext{ProjectID: foreign, IssueID: issueID})
			if err != nil {
				t.Fatal(err)
			}
			updated := selected.DB.Table("runs").Where("id = ?", runID).Update("execution_context", string(contextJSON))
			if updated.Error != nil || updated.RowsAffected != 1 {
				t.Fatalf("could not set selected run scope: rows=%d err=%v", updated.RowsAffected, updated.Error)
			}
			if current, found := selected.RunState(runID); !found || current.ExecutionContext.ProjectID != foreign {
				t.Fatal("selected run did not move in the fixture")
			}
			view(http.StatusForbidden)
		})
	}
}
