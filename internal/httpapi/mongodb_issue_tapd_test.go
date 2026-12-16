// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoFixedExecutionTAPDIssues(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-mongo-tapd-fixture-session")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_MCP_TOKEN", "")
	first, stores := openMongoAnalyticsAPI(t, ctx, db, false)
	client, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		disconnect, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Disconnect(disconnect); err != nil {
			t.Error(err)
		}
	})
	second, peer := openMongoAnalyticsAPI(t, ctx, client.Database(db.Name()), false)

	var calls atomic.Int64
	var refreshed atomic.Bool
	var fail atomic.Bool
	var wrongID atomic.Bool
	var browserReads atomic.Int64
	gate := make(chan string, 6)
	release := make(chan struct{})
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name      string `json:"name"`
				Arguments struct {
					Tool string `json:"tool_name"`
					Args struct {
						Workspace string `json:"workspace_id"`
						ID        string `json:"id"`
					} `json:"tool_args"`
				} `json:"arguments"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("fixture RPC decode: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		auth := r.Header.Get("Authorization")
		if auth != "Bearer fixture-alpha" && auth != "Bearer fixture-beta" {
			t.Errorf("wrong project connector credential: %q", auth)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"tapd-fixture","version":"1"}}}`, req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/call":
			calls.Add(1)
			query := req.Params.Arguments
			if req.Params.Name != "proxy_execute_tool" || !slices.Contains([]string{"stories_get", "bugs_get", "tasks_get"}, query.Tool) || query.Args.Workspace != "10000000" && query.Args.Workspace != "20000000" {
				t.Errorf("unexpected TAPD operation: %+v", req.Params)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if query.Args.ID == "301" || query.Args.ID == "302" {
				gate <- query.Args.ID
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			if fail.Load() {
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"error":{"code":-32000,"message":"fixture failure"}}`, req.ID)
				return
			}
			id := query.Args.ID
			if wrongID.Load() {
				id = "920"
			}
			data := map[string]string{"id": id, "owner": "Other(tapd-handler);ignored", "current_owner": "tapd-handler", "status": "open",
				"priority": "2", "priority_label": "High", "name": "Original", "title": "Original bug", "description": "Upstream body"}
			if refreshed.Load() {
				data["name"], data["description"], data["status"] = "Updated", "Updated body", "closed"
			}
			if query.Args.ID == "410" {
				data["name"], data["description"] = "Browser TAPD item", "Browser provider description"
				if browserReads.Add(1) > 1 {
					data["name"], data["description"] = "Updated browser TAPD item", "Updated browser provider description"
				}
			}
			payload, _ := json.Marshal(map[string]any{"data": []any{data}})
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":%q}]}}`, req.ID, payload)
		default:
			t.Errorf("fixture unexpected MCP method %q", req.Method)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(gateway.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	identity := func(login string) (domain.User, map[string]string) {
		t.Helper()
		user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		token := "fixture-mongo-tapd-" + login
		if err := stores.Tokens.PutAPIToken(domain.APIToken{ID: login, UserID: user.ID, TokenHash: insightTokenHash(token)}); err != nil {
			t.Fatal(err)
		}
		return user, map[string]string{"Authorization": "Bearer " + token}
	}
	owner, ownerAuth := identity("tapd-alpha")
	other, otherAuth := identity("tapd-beta")
	writer, writerAuth := identity("tapd-writer")
	viewer, viewerAuth := identity("tapd-viewer")
	handler, _ := identity("tapd-handler")
	admin, adminAuth := identity("tapd-admin")
	if err := stores.Accounts.SetUserPlatformRole(admin.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		id      string
		owner   int64
		members []domain.ProjectMember
	}{
		{"alpha", owner.ID, []domain.ProjectMember{{UserID: writer.ID, Role: domain.ProjectRoleMember}, {UserID: viewer.ID, Role: domain.ProjectRoleViewer}}},
		{"beta", other.ID, nil},
	} {
		if err := stores.Projects.PutProject(domain.Project{ID: item.id, OwnerID: item.owner, Name: item.id, Members: item.members, TAPDWorkspaceID: "10000000"}); err != nil {
			t.Fatal(err)
		}
		if _, err := stores.Repositories.SaveRepository(ctx, domain.Repository{ID: "repo-" + item.id, Name: "Repository", ProjectID: item.id,
			CloneURL: "https://github.com/fixture/" + item.id + ".git", DefaultBranch: "main"}, domain.Repository{}, repositorystore.Actor{UserID: item.owner}); err != nil {
			t.Fatal(err)
		}
		if err := stores.Workflows.PutWorkflow(domain.WorkflowDefinition{ID: "loop-" + item.id, Name: "LOOP", ProjectID: item.id,
			Nodes: []domain.WorkflowNode{{ID: "build", Type: "script"}}}); err != nil {
			t.Fatal(err)
		}
		server := domain.MCPServerDefinition{ID: "tapd-" + item.id, Name: "TAPD fixture", MarketID: "70", Scope: "project", ProjectID: item.id,
			Transport: "http", URL: gateway.URL, Headers: map[string]string{"Authorization": "Bearer fixture-" + item.id}}
		if _, err := stores.Assets.SaveMCPServers(assetstore.MCPServerChange{Definition: server}); err != nil {
			t.Fatal(err)
		}
	}
	const importPath = "/api/issues/import-tapd"
	input := func(project, kind, workspace, id string) tapdIssueImportRequest {
		return tapdIssueImportRequest{ProjectID: project, URL: "测试链接 https://www.tapd.cn/tapd_fe/" + workspace + "/" + kind + "/detail/" + id,
			WorkflowID: "loop-" + project, RepositoryIDs: []string{"repo-" + project}}
	}
	call := func(api http.Handler, credentials map[string]string, method, path string, payload any, want int) domain.Issue {
		t.Helper()
		res := requestWithHeaders(t, api, method, path, payload, credentials)
		if res.Code != want {
			t.Fatalf("%s %s status %d want %d: %s", method, path, res.Code, want, res.Body)
		}
		var issue domain.Issue
		if want == http.StatusOK {
			if err := json.Unmarshal(res.Body.Bytes(), &issue); err != nil {
				t.Fatal(err)
			}
		}
		return issue
	}
	req := input("alpha", "story", "10000000", "300")
	call(first, nil, "POST", importPath, req, http.StatusUnauthorized)
	call(first, viewerAuth, "POST", importPath, req, http.StatusForbidden)
	invalid := req
	invalid.WorkflowID = "loop-beta"
	call(first, ownerAuth, "POST", importPath, invalid, http.StatusBadRequest)
	invalid = req
	invalid.RepositoryID = "repo-beta"
	call(first, ownerAuth, "POST", importPath, invalid, http.StatusBadRequest)
	main := "main"
	invalid = req
	invalid.BaseBranch = &main
	call(first, ownerAuth, "POST", importPath, invalid, http.StatusBadRequest)
	if calls.Load() != 0 {
		t.Fatal("a denied command called TAPD")
	}
	branch := "feature/existing"
	req.BaseBranch = &branch
	imported := call(first, writerAuth, "POST", importPath, req, http.StatusOK)
	if imported.ID != "tapd-300" || imported.Number != 1 || imported.AssigneeUserID != handler.ID ||
		imported.BaseBranch != branch || imported.WorkflowID != "loop-alpha" || imported.ExternalRef == nil ||
		!imported.ExternalRef.Imported || imported.ExternalRef.ExternalID != "300" || imported.ExternalRef.ExternalType != "story" ||
		len(imported.Operations) != 1 || imported.Operations[0].ActorUserID != writer.ID {
		t.Fatalf("native import: %+v", imported)
	}
	if _, err := peer.Issues.PatchIssue(imported.ID, func(issue *domain.Issue) error {
		issue.Status = "done"
		issue.LatestTaskID = "retained-task"
		issue.Clarification.SessionID = "retained-session"
		issue.Clarification.Summary = "retained summary"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	previous, _ := peer.Issues.Issue(imported.ID)
	req.BaseBranch = nil
	same := call(second, writerAuth, "POST", importPath, req, http.StatusOK)
	if same.BaseBranch != branch || !same.UpdatedAt.Equal(previous.UpdatedAt) || len(same.Operations) != 1 || same.Clarification.SessionID != "retained-session" {
		t.Fatalf("idempotent reimport: %+v", same)
	}
	resync := "/api/issues/" + imported.ID + "/resync-tapd"
	call(second, viewerAuth, "POST", resync, nil, http.StatusForbidden)
	fail.Store(true)
	call(first, writerAuth, "POST", resync, nil, http.StatusBadGateway)
	fail.Store(false)
	wrongID.Store(true)
	call(first, writerAuth, "POST", resync, nil, http.StatusBadGateway)
	wrongID.Store(false)
	refreshed.Store(true)
	updated := call(first, writerAuth, "POST", resync, nil, http.StatusOK)
	if updated.Title != "Updated" || updated.Description != "Updated body" || updated.ExternalRef.ExternalState != "closed" ||
		updated.Status != previous.Status || updated.LatestTaskID != previous.LatestTaskID || !updated.CompletedAt.Equal(previous.CompletedAt) ||
		updated.AssigneeUserID != previous.AssigneeUserID || updated.Clarification.SessionID != previous.Clarification.SessionID ||
		updated.BaseBranch != branch || len(updated.Operations) != 2 || updated.Operations[1].Action != "resync-tapd" {
		t.Fatalf("resync changed stored lifecycle or lost audit: %+v", updated)
	}
	same = call(second, writerAuth, "POST", resync, nil, http.StatusOK)
	if len(same.Operations) != 2 || !same.UpdatedAt.Equal(updated.UpdatedAt) {
		t.Fatalf("duplicate resync changed history: %+v", same)
	}
	switchBranch := "feature/next-checkout"
	req.BaseBranch = &switchBranch
	changed := call(first, writerAuth, "POST", importPath, req, http.StatusOK)
	if changed.BaseBranch != switchBranch || changed.Clarification.SessionID != "" ||
		changed.Clarification.Summary != "retained summary" || len(changed.Operations) != 3 {
		t.Fatalf("changed checkout did not reset only the code session: %+v", changed)
	}
	for _, tc := range []struct{ kind, workspace, want string }{
		{"bug", "10000000", "tapd-10000000-bug-300"},
		{"task", "10000000", "tapd-task-300"},
		{"story", "20000000", "tapd-20000000-story-300"},
	} {
		issue := call(first, ownerAuth, "POST", importPath, input("alpha", tc.kind, tc.workspace, "300"), http.StatusOK)
		if issue.ID != tc.want || issue.ExternalRef.ExternalType != tc.kind {
			t.Fatalf("distinct TAPD source identity: %+v", issue)
		}
	}

	startImport := func(api http.Handler, credentials map[string]string, req tapdIssueImportRequest) <-chan int {
		status := make(chan int, 1)
		go func() { status <- requestWithHeaders(t, api, "POST", importPath, req, credentials).Code }()
		return status
	}
	waitGateway := func(id string, count int) {
		t.Helper()
		for range count {
			select {
			case got := <-gate:
				if got != id {
					t.Fatalf("unexpected blocked provider id %q, want %q", got, id)
				}
			case <-time.After(8 * time.Second):
				t.Fatalf("provider read %q did not reach the controlled gate", id)
			}
		}
	}
	revoked := startImport(first, adminAuth, input("alpha", "story", "10000000", "302"))
	waitGateway("302", 1)
	if err := peer.Accounts.SetUserPlatformRole(admin.ID, ""); err != nil {
		t.Fatal(err)
	}
	one := startImport(first, ownerAuth, input("alpha", "story", "10000000", "301"))
	two := startImport(second, otherAuth, input("beta", "story", "10000000", "301"))
	waitGateway("301", 2)
	close(release)
	if status := <-revoked; status != http.StatusForbidden {
		t.Fatalf("role revoked during fetch returned %d", status)
	}
	if _, found := peer.Issues.Issue("tapd-302"); found {
		t.Fatal("revoked actor persisted an issue")
	}
	codes := []int{<-one, <-two}
	slices.Sort(codes)
	if !slices.Equal(codes, []int{http.StatusOK, http.StatusConflict}) {
		t.Fatalf("cross-project claim results = %v", codes)
	}
	winner, found := peer.Issues.Issue("tapd-301")
	if !found || len(winner.Operations) != 1 {
		t.Fatalf("cross-project claim missing single durable issue: %+v", winner)
	}
	for _, issue := range peer.Issues.Issues() {
		if issue.ExternalRef != nil && issue.ExternalRef.ExternalID == "301" && issue.ID != winner.ID {
			t.Fatalf("duplicate cross-project binding %s", issue.ID)
		}
	}
	credentials := ownerAuth
	if winner.ProjectID == "beta" {
		credentials = otherAuth
	}
	retry := call(second, credentials, "POST", importPath, input(winner.ProjectID, "story", "10000000", "301"), http.StatusOK)
	if retry.ID != winner.ID || len(retry.Operations) != 1 || !retry.UpdatedAt.Equal(winner.UpdatedAt) {
		t.Fatalf("replay did not recover stored winner: %+v", retry)
	}
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
		if err := stores.Projects.PutProject(domain.Project{ID: "unconfigured-tapd", Name: "Unconfigured TAPD project", OwnerID: owner.ID}); err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(first)
		defer server.Close()
		signer := auth.NewClient(auth.Config{SessionSecret: os.Getenv("AGENTFLOW_SESSION_SECRET")})
		cookies := map[string]string{}
		for role, user := range map[string]domain.User{"OWNER": owner, "VIEWER": viewer} {
			cookie, err := signer.SignUser(&auth.User{ID: user.ID, LoginName: user.LoginName, AuthTime: time.Now().UTC()})
			if err != nil {
				t.Fatal(err)
			}
			cookies[role] = cookie
		}
		verifyFixedExecutionBrowserControls(t, ctx, server.URL, "tapd-issues", "alpha", "", cookies)
		issue, found := peer.Issues.Issue("tapd-410")
		if !found || issue.ProjectID != "alpha" || issue.WorkflowID != "loop-alpha" ||
			issue.RepositoryID != "repo-alpha" || issue.BaseBranch != "feature/browser" ||
			issue.Title != "Updated browser TAPD item" || len(issue.Operations) != 2 ||
			issue.Operations[1].Action != "resync-tapd" || browserReads.Load() != 2 {
			t.Fatalf("browser did not persist both scoped TAPD operations: %+v", issue)
		}
	}
}
