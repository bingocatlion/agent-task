// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestClarificationWriteBackUsesSelectedAuthorityAndFencesProviderResults(t *testing.T) {
	testClarificationWriteBackUsesSelectedAuthority(t, cvAStore(t))
}

func TestMySQLClarificationWriteBackUsesSelectedAuthority(t *testing.T) {
	t.Setenv("AGENTFLOW_TEST_MYSQL_DSN", os.Getenv("MANTIS_TEST_MYSQL_CLARIFICATION_WRITEBACK_DSN"))
	testClarificationWriteBackUsesSelectedAuthority(t, openSelectedMySQLFixture(t))
}

func TestPostgresClarificationWriteBackUsesSelectedAuthority(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN", os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_CLARIFICATION_WRITEBACK_DSN"))
	testClarificationWriteBackUsesSelectedAuthority(t, openSelectedPostgresFixture(t))
}

func testClarificationWriteBackUsesSelectedAuthority(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "clarification-writeback-test-session")

	primary := cvAStore(t)
	const sourceProject = "clarification-writeback-source"
	const destinationProject = "clarification-writeback-destination"
	actor := domain.User{ID: 54210, LoginName: "tracker-clarification-owner"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, store := range []*repo.Store{primary, selected} {
		must(store.PutUser(actor))
		must(store.PutProject(domain.Project{ID: sourceProject, OwnerID: actor.ID, TAPDWorkspaceID: "81"}))
	}
	must(selected.PutUser(domain.User{ID: 54211, LoginName: "clarification-destination-owner"}))
	must(selected.PutProject(domain.Project{ID: destinationProject, OwnerID: 54211}))

	t.Run("analysis uses the selected account", func(t *testing.T) {
		_, err := primary.UpdateUserCredentials(actor.ID, repo.UserCredentialUpdate{CodexAPIKey: "fixture-primary-analysis"})
		must(err)
		_, err = selected.UpdateUserCredentials(actor.ID, repo.UserCredentialUpdate{CodexAPIKey: "fixture-selected-analysis"})
		must(err)
		d := deps{repo: primary, issueStore: selected.IssuesRepo, accountStore: selected.UsersRepo}
		stream := &streamHandlers{deps: &d}
		issue := domain.Issue{ProjectID: sourceProject, AssigneeUserID: actor.ID}
		requests := []chatClarifyRequest{{ActorUserID: actor.ID, actorLogin: actor.LoginName}, {}}
		for _, request := range requests {
			user, loadErr := stream.clarifyUser(issue, request)
			if loadErr != nil || user.ID != actor.ID || user.CodexAPIKey != "fixture-selected-analysis" {
				t.Fatal("clarification analysis did not resolve the selected actor or responsible account")
			}
		}
		issue.AssigneeUserID = 0
		if user, loadErr := stream.clarifyUser(issue, chatClarifyRequest{}); loadErr != nil || user.CodexAPIKey != "fixture-selected-analysis" {
			t.Fatal("clarification did not resolve the owner from the selected repository")
		}
		for _, stale := range []chatClarifyRequest{{ActorUserID: actor.ID}, {ActorUserID: actor.ID, actorLogin: "another-platform-account"}} {
			if user, loadErr := stream.clarifyUser(issue, stale); loadErr == nil || user.ID != 0 {
				t.Fatal("a stale or incomplete bot identity received analysis credentials")
			}
		}
		d.accountStore = struct{ accountstore.Store }{selected.UsersRepo}
		if user, loadErr := stream.clarifyUser(issue, requests[0]); loadErr == nil || user.ID != 0 {
			t.Fatal("an account-only repository fell back to primary analysis credentials")
		}
	})
	var primaryCalls, selectedCalls atomic.Int32
	primaryProvider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		primaryCalls.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(primaryProvider.Close)
	selectedProvider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer selected-clarification-fixture" {
			t.Error("write-back used the wrong project credentials")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var call struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name      string `json:"name"`
				Arguments struct {
					Tool string `json:"tool_name"`
					Args struct {
						Workspace string `json:"workspace_id"`
						Entry     string `json:"entry_id"`
					} `json:"tool_args"`
				} `json:"arguments"`
			} `json:"params"`
		}
		if err := json.NewDecoder(req.Body).Decode(&call); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch call.Method {
		case "initialize":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2024-11-05","capabilities":{}}}`, call.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/call":
			args := call.Params.Arguments
			if call.Params.Name != "proxy_execute_tool" || args.Tool != "comments_create" || args.Args.Workspace != "81" {
				t.Errorf("unexpected TAPD request: %+v", call.Params)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			selectedCalls.Add(1)
			_, err := selected.PatchIssue("tapd-"+args.Args.Entry, func(issue *domain.Issue) error {
				issue.Title = "Edited while provider was responding"
				if args.Args.Entry == "59002" {
					issue.ProjectID = destinationProject
				}
				if args.Args.Entry == "59003" {
					issue.Clarification.Summary = "Superseding summary"
					issue.Clarification.WriteBackFingerprint = "superseding-fingerprint"
				}
				return nil
			})
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":"{}"}]}}`, call.ID)
		default:
			t.Errorf("unexpected MCP method: %s", call.Method)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(selectedProvider.Close)
	for _, fixture := range []struct {
		store *repo.Store
		url   string
	}{
		{primary, primaryProvider.URL},
		{selected, selectedProvider.URL},
	} {
		must(fixture.store.PutMCPServer(domain.MCPServerDefinition{ID: "tapd-clarification-fixture",
			ProjectID: sourceProject, Scope: "project", Transport: "http", Name: "tapd",
			MarketID: "tapd", URL: fixture.url, Headers: map[string]string{"Authorization": "Bearer selected-clarification-fixture"}}))
	}
	cfg := domain.SyncConfig{TAPDMCPURL: primaryProvider.URL}
	service := tracker.NewService()
	service.ConfigureWithStore(cfg, primary)
	must(primary.PutSyncConfig(cfg))
	for _, entry := range []string{"59001", "59002", "59003"} {
		must(selected.PutIssue(domain.Issue{ID: "tapd-" + entry, ProjectID: sourceProject, Source: "tapd",
			Title: "Initial title", Kind: "requirement", AssigneeUserID: actor.ID,
			ExternalRef:   &domain.ExternalRef{Source: "tapd", ExternalID: entry, ExternalType: "story"},
			Clarification: domain.ClarificationAssessment{Summary: "Ready to synchronize", Status: domain.ClarificationReady}}))
	}
	router, background := NewWithNotificationsAndBackground(t.Context(), primary, engine.New(primary, runtime.NewManager(t.TempDir())),
		service, "", "", notification.New(primary), BackgroundOptions{ExecutionStorage: ExecutionHTTPStorage{
			Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo,
			Assets: selected.CatalogRepo, Repositories: selected.CatalogRepo,
		}})
	t.Cleanup(background.Stop)

	retry := func(t *testing.T, entry string, status int) domain.Issue {
		t.Helper()
		requestJSONAuthed[map[string]any](t, router, actor, http.MethodPost, "/api/issues/tapd-"+entry+"/clarification",
			map[string]bool{"retry": true}, status)
		issue, _ := selected.Issue("tapd-" + entry)
		return issue
	}
	t.Run("preserves concurrent issue edit", func(t *testing.T) {
		got := retry(t, "59001", http.StatusOK)
		if got.Title != "Edited while provider was responding" || got.Clarification.WriteBackStatus != "succeeded" {
			t.Errorf("write-back did not preserve the selected issue edit: title=%q status=%s", got.Title, got.Clarification.WriteBackStatus)
		}
	})
	t.Run("refuses a late result after a project move", func(t *testing.T) {
		got := retry(t, "59002", http.StatusConflict)
		if got.ProjectID != destinationProject || got.Clarification.WriteBackStatus == "succeeded" {
			t.Errorf("late provider result changed the moved issue: project=%q status=%s", got.ProjectID, got.Clarification.WriteBackStatus)
		}
	})
	t.Run("refuses a superseded summary", func(t *testing.T) {
		got := retry(t, "59003", http.StatusConflict)
		if got.Clarification.Summary != "Superseding summary" || got.Clarification.WriteBackStatus == "succeeded" {
			t.Errorf("late provider result changed the new clarification: %+v", got.Clarification)
		}
	})
	if got := primaryCalls.Load(); got != 0 || selectedCalls.Load() != 3 {
		t.Errorf("wrong provider traffic: primary=%d selected=%d", got, selectedCalls.Load())
	}
}
