// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestTAPDUsesSelectedExecutionStores(t *testing.T) {
	testTAPDSelectedStore(t, cvAStore(t))
}

func TestTAPDUsesSelectedMySQL(t *testing.T) {
	testTAPDSelectedStore(t, openSelectedMySQLFixture(t))
}

func openSelectedMySQLFixture(t *testing.T) *repo.Store {
	t.Helper()
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("isolated loopback MySQL fixture required")
	}
	if !loopbackMySQLDSN(dsn) {
		t.Fatal("selected execution storage acceptance requires a loopback MySQL fixture")
	}
	selected, err := repo.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	return selected
}

func TestTAPDUsesSelectedPostgres(t *testing.T) {
	testTAPDSelectedStore(t, openSelectedPostgresFixture(t))
}

func openSelectedPostgresFixture(t *testing.T) *repo.Store {
	t.Helper()
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN")
	if dsn == "" {
		t.Skip("isolated loopback PostgreSQL fixture required")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/mantis_test_") || target.Query().Get("sslmode") != "verify-full" {
		t.Fatal("selected execution storage acceptance requires a loopback PostgreSQL fixture with verified TLS")
	}
	selected, err := repo.OpenPostgresExecution(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	return selected
}

func testTAPDSelectedStore(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-tapd-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	primary := cvAStore(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const (
		projectID   = "selected-tapd-project"
		foreignID   = "selected-tapd-foreign"
		repository  = "selected-tapd-repository"
		workflow    = "selected-tapd-workflow"
		assetID     = "selected-tapd-mcp"
		externalID  = "1020000000555050001"
		rejectedID  = "1020000000555050002"
		legacyID    = "1020000000555050003"
		issueID     = "tapd-" + externalID
		tapdURLBase = "https://www.tapd.cn/10200000/prong/stories/view/"
	)
	owner := domain.User{ID: 90128, LoginName: "selected-tapd-owner"}
	assignee := domain.User{ID: 90129, LoginName: "tapd-handler"}
	shadow := domain.User{ID: 90130, LoginName: assignee.LoginName}
	must(primary.PutUser(shadow))
	must(selected.PutUser(owner))
	must(selected.PutUser(assignee))
	must(primary.PutProject(domain.Project{ID: projectID, Name: "Control project", OwnerID: shadow.ID}))
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected project", OwnerID: owner.ID}))
	must(selected.PutProject(domain.Project{ID: foreignID, Name: "Other project", OwnerID: owner.ID}))
	must(selected.PutRepository(domain.Repository{ID: repository, Name: "Selected repository", ProjectID: projectID, DefaultBranch: "main"}))
	must(selected.PutWorkflow(domain.WorkflowDefinition{ID: workflow, Name: "Selected LOOP", ProjectID: projectID}))
	must(selected.PutIssue(domain.Issue{ID: "tapd-" + legacyID, Title: "Unbound TAPD issue", Source: "tapd", Status: "todo"}))
	must(primary.PutIssue(domain.Issue{
		ID: issueID, ProjectID: projectID, Title: "Control copy", Source: "tapd",
		ExternalRef: &domain.ExternalRef{Source: "tapd", ExternalID: externalID, ExternalURL: tapdURLBase + externalID},
	}))

	var primaryCalls, reads atomic.Int32
	primaryGateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryCalls.Add(1)
		http.Error(w, "control endpoint must be unused", http.StatusForbidden)
	}))
	t.Cleanup(primaryGateway.Close)
	selectedGateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer selected-fixture" {
			t.Error("TAPD request did not use the selected project credential")
			http.Error(w, "unexpected credential", http.StatusUnauthorized)
			return
		}
		var req struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params struct {
				Arguments struct {
					Tool string `json:"tool_name"`
					Args struct {
						ID string `json:"id"`
					} `json:"tool_args"`
				} `json:"arguments"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}}`, req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/call":
			requestedID := req.Params.Arguments.Args.ID
			switch requestedID {
			case externalID, rejectedID, legacyID:
			default:
				t.Errorf("unexpected TAPD work item %q", requestedID)
				http.Error(w, "invalid work item", http.StatusBadRequest)
				return
			}
			if req.Params.Arguments.Tool != "stories_get" {
				t.Errorf("unexpected TAPD call for %s", requestedID)
				http.Error(w, "invalid tool", http.StatusBadRequest)
				return
			}
			read := reads.Add(1)
			if read == 3 {
				issue, _ := selected.Issue(issueID)
				issue.ProjectID = foreignID
				if err := selected.PutIssue(issue); err != nil {
					t.Error(err)
				}
			}
			if requestedID == rejectedID {
				if err := selected.DeleteRepository(repository); err != nil {
					t.Error(err)
				}
			}
			data := fmt.Sprintf(`[{"Story":{"id":%q,"name":"Provider revision %d","owner":"tapd-handler","status":"open"}}]`, requestedID, read)
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":%q}]}}`, req.ID, data)
		default:
			t.Errorf("unexpected MCP method %q", req.Method)
			http.Error(w, "invalid method", http.StatusBadRequest)
		}
	}))
	t.Cleanup(selectedGateway.Close)
	putMCP := func(store *repo.Store, endpoint, token string) {
		must(store.PutMCPServer(domain.MCPServerDefinition{ID: assetID, Name: "TAPD MCP", ProjectID: projectID,
			MarketID: "70", Scope: "project", Transport: "http", URL: endpoint, Headers: map[string]string{"Authorization": token}}))
	}
	putMCP(primary, primaryGateway.URL, "Bearer control-fixture")
	putMCP(selected, selectedGateway.URL, "Bearer selected-fixture")
	must(primary.PutSyncConfig(domain.SyncConfig{TAPDMCPURL: primaryGateway.URL, AutoSyncIntervalSec: 300}))
	execution := engine.New(primary, runtime.NewManager(t.TempDir()))
	router, background := NewWithNotificationsAndBackground(t.Context(), primary, execution, tracker.NewService(), "", "", notification.New(primary), BackgroundOptions{
		ExecutionStorage: ExecutionHTTPStorage{
			Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo,
			Workflows: selected.CatalogRepo, Assets: selected.CatalogRepo, Runs: selected.RunsRepo, Repositories: selected.CatalogRepo,
		},
	})
	t.Cleanup(background.Stop)
	importPath := "/api/issues/import-tapd"
	branch := "feature/tapd-work"
	importRequest := tapdIssueImportRequest{ProjectID: projectID, RepositoryID: repository, WorkflowID: workflow, URL: tapdURLBase + externalID, BaseBranch: &branch}
	imported := requestJSONAuthed[domain.Issue](t, router, owner, http.MethodPost, importPath, importRequest, http.StatusOK)
	if imported.ID != issueID || imported.Title != "Provider revision 1" || imported.AssigneeUserID != assignee.ID ||
		imported.RepositoryID != repository || imported.WorkflowID != workflow || imported.BaseBranch != branch {
		t.Fatalf("import did not use the selected provider, account and catalog: %+v", imported)
	}
	imported.Status = "in_review"
	imported.Clarification.Summary = "Local clarification"
	must(selected.PutIssue(imported))
	must(selected.PutComment(domain.IssueComment{ID: "selected-tapd-comment", IssueID: issueID, Body: "Local comment"}))

	resyncPath := "/api/issues/" + issueID + "/resync-tapd"
	requestJSONAuthed[domain.Issue](t, router, owner, http.MethodPost, resyncPath, nil, http.StatusOK)
	refreshed, _ := selected.Issue(issueID)
	if refreshed.Title != "Provider revision 2" || refreshed.Status != "in_review" ||
		refreshed.RepositoryID != repository || refreshed.WorkflowID != workflow || refreshed.AssigneeUserID != assignee.ID ||
		refreshed.Clarification.Summary != "Local clarification" || len(selected.Comments(issueID)) != 1 ||
		len(refreshed.Operations) != 1 || refreshed.Operations[0].Action != "resync-tapd" || refreshed.Operations[0].ActorUserID != owner.ID {
		t.Fatalf("resync did not preserve local work and write its audit: %+v", refreshed)
	}

	requestJSONAuthed[map[string]any](t, router, owner, http.MethodPost, resyncPath, nil, http.StatusConflict)
	moved, _ := selected.Issue(issueID)
	if moved.ProjectID != foreignID || moved.Title != refreshed.Title || len(moved.Operations) != 1 {
		t.Fatalf("a stale resync changed the moved issue: %+v", moved)
	}
	requestJSONAuthed[map[string]any](t, router, owner, http.MethodPost, importPath, importRequest, http.StatusConflict)
	importRequest.URL = tapdURLBase + legacyID
	legacy := requestJSONAuthed[domain.Issue](t, router, owner, http.MethodPost, importPath, importRequest, http.StatusOK)
	if legacy.ID != "tapd-"+legacyID || legacy.ProjectID != projectID || legacy.Status != "todo" || legacy.Title != "Provider revision 4" {
		t.Fatalf("import did not adopt the legacy unbound issue: %+v", legacy)
	}
	importRequest.URL = tapdURLBase + rejectedID
	requestJSONAuthed[map[string]any](t, router, owner, http.MethodPost, importPath, importRequest, http.StatusBadRequest)
	if _, found := selected.Issue("tapd-" + rejectedID); found {
		t.Fatal("import left a partial issue after its repository binding failed")
	}
	control, _ := primary.Issue(issueID)
	if control.Title != "Control copy" || len(control.Operations) != 0 || primaryCalls.Load() != 0 || reads.Load() != 5 {
		t.Fatalf("provider or storage crossed the execution boundary: control=%+v, provider calls=%d/%d", control, primaryCalls.Load(), reads.Load())
	}
}
