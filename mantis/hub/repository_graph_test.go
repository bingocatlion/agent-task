package hub_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

type graphBuildResponse struct {
	ID     string `json:"id"`
	Branch string `json:"branch"`
	Commit string `json:"commit"`
	State  string `json:"state"`
}

type graphStatusResponse struct {
	Branch     string `json:"branch"`
	RemoteHead string `json:"remote_head"`
	State      string `json:"state"`
	Stale      bool   `json:"stale"`
	Snapshot   *struct {
		ID      string `json:"id"`
		Commit  string `json:"commit"`
		Content string `json:"content_sha256"`
	} `json:"snapshot"`
}

type graphQueryResponse struct {
	Scope  string              `json:"scope"`
	Status graphStatusResponse `json:"status"`
	Nodes  []struct {
		Name string `json:"name"`
	} `json:"nodes"`
}

func TestRepositoryGraph_DiscoversProjectRepositoriesThroughMCP(t *testing.T) {
	// Given a read-only Agent and a repository in each of two projects.
	f := newDispatchFixture(t)
	ctx := t.Context()
	f.request(t, "POST", "/projects", dispatchOwner, hub.Project{ID: "other"}, http.StatusOK, nil)
	var expected hub.RepositoryBinding
	f.request(t, "POST", "/repositories", dispatchOwner,
		hub.RepositoryInput{Project: "demo", Remote: "https://git.example.com/demo/graph.git"}, http.StatusOK, &expected)
	f.request(t, "POST", "/repositories", dispatchOwner,
		hub.RepositoryInput{Project: "other", Remote: "https://git.example.com/other/graph.git"}, http.StatusOK, nil)
	var reader hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner,
		hub.AgentInput{Project: "demo", Name: "Graph repository reader", Scope: "read"}, http.StatusOK, &reader)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	client := connect(t, server.URL, reader.Token)

	// When the Agent discovers the bindings it can use for graph queries.
	bindings, err := call[[]hub.RepositoryBinding](ctx, client, "list_repositories", map[string]string{"project": "demo"})

	// Then it receives the binding for its own project and cannot read another project's bindings.
	requireNoError(t, err)
	if len(bindings) != 1 || bindings[0] != expected {
		t.Fatalf("expected only the authorized graph repository, got %+v", bindings)
	}
	_, err = call[[]hub.RepositoryBinding](ctx, client, "list_repositories", map[string]string{"project": "other"})
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("cross-project repository discovery returned %v", err)
	}
}

func TestRepositoryGraph_OnlyCurrentBuildMovesTheDefaultGraph(t *testing.T) {
	f := newDispatchFixture(t)
	var repo hub.RepositoryBinding
	f.request(t, "POST", "/repositories", dispatchOwner, hub.RepositoryInput{Project: "demo", Remote: "https://git.example.com/graph/app.git"}, http.StatusOK, &repo)
	scope := "/projects/demo/repositories/" + repo.ID + "/graphs"
	a, b, c := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	sync := func(expected int, main, sha string) {
		t.Helper()
		refs := []map[string]string{{"name": main, "commit": sha}, {"name": "feature/refund", "commit": sha}}
		f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, map[string]any{"project": "demo",
			"repository_id": repo.ID, "expected_version": expected, "default_branch": main, "branches": refs}, http.StatusOK, nil)
	}
	prepare := func(branch, token string, response int) graphBuildResponse {
		t.Helper()
		var build graphBuildResponse
		f.request(t, "POST", "/graphs/builds", token, map[string]any{"project": "demo", "repository_id": repo.ID,
			"branch": branch, "indexer_version": "codegraph-1.5.0", "index_config_sha256": strings.Repeat("d", 64)}, response, &build)
		return build
	}
	publish := func(build graphBuildResponse, name string, expected int) {
		t.Helper()
		content, err := json.Marshal(map[string]any{
			"commit": build.Commit, "indexer_version": "codegraph-1.5.0", "index_config_sha256": strings.Repeat("d", 64),
			"coverage": map[string]any{"scope": ".", "files": 1, "languages": []string{"go"}, "unresolved": 0, "exclusions": []string{}},
			"nodes":    []map[string]any{{"id": "fn", "name": name, "kind": "function", "path": "main.go", "line": 1}},
			"edges":    []any{},
		})
		requireNoError(t, err)
		digest := sha256.Sum256(content)
		f.request(t, "POST", scope+"/builds/"+build.ID+"/publish", dispatchOwner, map[string]any{
			"content_sha256": hex.EncodeToString(digest[:]), "artifact": json.RawMessage(content),
		}, expected, nil)
	}
	status := func(query, token string, want int) graphStatusResponse {
		t.Helper()
		var view graphStatusResponse
		f.request(t, "GET", scope+"/status"+query, token, nil, want, &view)
		return view
	}
	query := func(mode, branch, commit, symbol string) graphQueryResponse {
		t.Helper()
		var view graphQueryResponse
		f.request(t, "POST", "/graphs/query", f.token, map[string]any{"project": "demo", "repository_id": repo.ID,
			"scope": mode, "branch": branch, "commit": commit, "symbol": symbol}, http.StatusOK, &view)
		return view
	}

	sync(0, "trunk", a)
	prepare("", f.token, http.StatusForbidden)
	first := prepare("", dispatchOwner, http.StatusOK)
	if first.Commit != a || first.Branch != "trunk" || first.State != "building" {
		t.Fatalf("expected to prepare current default branch, got %+v", first)
	}
	publish(first, "Refund", http.StatusOK)
	ready := status("", f.token, http.StatusOK)
	if ready.State != "ready" || ready.Stale || ready.Snapshot == nil || ready.Snapshot.Commit != a || ready.Snapshot.Content == "" {
		t.Fatalf("missing ready default snapshot: %+v", ready)
	}
	if view := query("default", "", "", "Refund"); len(view.Nodes) != 1 || view.Nodes[0].Name != "Refund" ||
		view.Scope != "default" || view.Status.Snapshot == nil || view.Status.Snapshot.Commit != a {
		t.Fatalf("default graph appeared unqueryable: %+v", view)
	}
	dev := prepare("feature/refund", dispatchOwner, http.StatusOK)
	if dev.State != "ready" {
		t.Fatalf("same commit and profile should reuse the artifact: %+v", dev)
	}
	devView := status("?branch=feature%2Frefund", f.token, http.StatusOK)
	if devView.Snapshot == nil || devView.Snapshot.ID != ready.Snapshot.ID {
		t.Fatal("development branch did not reuse the shared commit snapshot")
	}

	sync(1, "trunk", b)
	older := prepare("", dispatchOwner, http.StatusOK)
	pending := status("", f.token, http.StatusOK)
	if !pending.Stale || pending.RemoteHead != b || pending.Snapshot == nil || pending.Snapshot.Commit != a {
		t.Fatalf("missing last ready default while building: %+v", pending)
	}
	if view := query("branch", "trunk", "", "Refund"); len(view.Nodes) != 0 || !view.Status.Stale {
		t.Fatalf("branch query silently searched an older commit: %+v", view)
	}
	if view := query("default", "", "", "Refund"); len(view.Nodes) != 1 || !view.Status.Stale {
		t.Fatalf("explicit baseline did not include the stale graph: %+v", view)
	}
	f.request(t, "POST", scope+"/builds/"+older.ID+"/fail", f.token,
		map[string]string{"code": "indexer_failed"}, http.StatusForbidden, nil)
	f.request(t, "POST", scope+"/builds/"+older.ID+"/fail", dispatchOwner,
		map[string]string{"code": "indexer_failed"}, http.StatusOK, nil)
	failed := status("", f.token, http.StatusOK)
	if failed.State != "failed" || !failed.Stale || failed.Snapshot == nil || failed.Snapshot.Commit != a {
		t.Fatalf("a build failure hid the last usable default graph: %+v", failed)
	}
	sync(2, "trunk", c)
	f.request(t, "POST", "/graphs/builds", dispatchOwner, map[string]any{"project": "demo", "repository_id": repo.ID,
		"expected_commit": b, "indexer_version": "codegraph-1.5.0", "index_config_sha256": strings.Repeat("d", 64)}, http.StatusConflict, nil)
	newer := prepare("", dispatchOwner, http.StatusOK)
	f.request(t, "POST", scope+"/builds/"+newer.ID+"/publish", dispatchOwner, map[string]any{
		"content_sha256": strings.Repeat("0", 64), "artifact": json.RawMessage("{}"),
	}, http.StatusBadRequest, nil)
	publish(newer, "RefundV3", http.StatusOK)
	publish(older, "RefundV2", http.StatusOK)
	f.request(t, "POST", scope+"/builds/"+newer.ID+"/fail", dispatchOwner,
		map[string]string{"code": "indexer_failed"}, http.StatusOK, nil)
	final := status("", f.token, http.StatusOK)
	if final.State != "ready" || final.RemoteHead != c || final.Snapshot == nil || final.Snapshot.Commit != c {
		t.Fatalf("late artifact replaced the current default graph: %+v", final)
	}
	if view := query("commit", "", b, "RefundV2"); len(view.Nodes) != 1 || view.Status.Snapshot == nil || view.Status.Snapshot.Commit != b {
		t.Fatalf("the authorized late historical build could not be read by commit: %+v", view)
	}
	publish(newer, "RefundV3", http.StatusOK)
	publish(newer, "DifferentBytes", http.StatusConflict)

	sync(3, "new-default", b)
	changed := status("", f.token, http.StatusOK)
	if changed.Branch != "new-default" || changed.RemoteHead != b || changed.Snapshot != nil {
		t.Fatalf("new default showed the old default branch's graph: %+v", changed)
	}
	if reuse := prepare("", dispatchOwner, http.StatusOK); reuse.State != "ready" {
		t.Fatalf("failed to reuse the late historical build at the new default: %+v", reuse)
	}
	status("?branch=trunk", f.token, http.StatusNotFound)
	f.request(t, "POST", "/projects", dispatchOwner, hub.Project{ID: "other"}, http.StatusOK, nil)
	var other hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "other", Name: "Other", Scope: "read"}, http.StatusOK, &other)
	status("", other.Token, http.StatusForbidden)

	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	request := map[string]string{"project": "demo", "repository_id": repo.ID}
	mcp, err := call[graphStatusResponse](t.Context(), connect(t, server.URL, f.token), "get_repo_graph_status", request)
	requireNoError(t, err)
	if mcp.Snapshot == nil || mcp.Branch != "new-default" || mcp.Snapshot.Commit != b {
		t.Fatalf("MCP returned the wrong default graph %+v", mcp)
	}
	_, err = call[graphStatusResponse](t.Context(), connect(t, server.URL, other.Token), "get_repo_graph_status", request)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("cross-project MCP graph status returned %v", err)
	}
	var reader hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: "Restricted reader", Scope: "read"}, http.StatusOK, &reader)
	refPolicy := map[string]any{"project": "demo", "repository_id": repo.ID, "expected_version": 0, "mode": "restricted",
		"grants": map[string][]string{reader.ID: {"feature/refund"}}}
	f.request(t, "POST", "/repositories/ref-access", dispatchOwner, refPolicy, http.StatusOK, nil)
	var visible branchInventoryResponse
	f.request(t, "GET", "/projects/demo/repositories/"+repo.ID+"/branches", reader.Token, nil, http.StatusOK, &visible)
	if visible.DefaultBranch != "" || len(visible.Branches) != 1 || visible.Branches[0].Name != "feature/refund" {
		t.Fatalf("restricted branch inventory disclosed an ungranted ref: %+v", visible)
	}
	status("", reader.Token, http.StatusForbidden)
	status("?branch=new-default", reader.Token, http.StatusForbidden)
	client := connect(t, server.URL, reader.Token)
	private := map[string]string{"project": "demo", "repository_id": repo.ID, "scope": "commit", "commit": c, "symbol": "RefundV3"}
	hidden, err := call[graphQueryResponse](t.Context(), client, "query_repo_graph", private)
	requireNoError(t, err)
	if hidden.Status.Snapshot != nil || len(hidden.Nodes) != 0 {
		t.Fatalf("historical graph disclosed an ungranted commit: %+v", hidden)
	}
	prepare("feature/refund", dispatchOwner, http.StatusOK)
	allowed := map[string]string{"project": "demo", "repository_id": repo.ID, "scope": "branch", "branch": "feature/refund", "symbol": "RefundV2"}
	graph, err := call[graphQueryResponse](t.Context(), client, "query_repo_graph", allowed)
	requireNoError(t, err)
	if graph.Status.Snapshot == nil || graph.Status.Snapshot.Commit != b || len(graph.Nodes) != 1 {
		t.Fatalf("granted ref graph was not readable: %+v", graph)
	}
	refPolicy["expected_version"], refPolicy["grants"] = 1, map[string][]string{}
	f.request(t, "POST", "/repositories/ref-access", dispatchOwner, refPolicy, http.StatusOK, nil)
	_, err = call[graphQueryResponse](t.Context(), client, "query_repo_graph", allowed)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("cached MCP graph query survived revocation: %v", err)
	}
}
