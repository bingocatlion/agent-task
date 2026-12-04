package hub_test

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

type branchInventoryResponse struct {
	Version       int64  `json:"version"`
	DefaultBranch string `json:"default_branch"`
	Branches      []struct {
		Name   string `json:"name"`
		Commit string `json:"commit"`
	} `json:"branches"`
}

func TestRepositoryBranches_InventoryUsesOneCompleteVersion(t *testing.T) {
	f := newDispatchFixture(t)
	var repo hub.RepositoryBinding
	f.request(t, "POST", "/repositories", dispatchOwner, hub.RepositoryInput{Project: "demo", Remote: "https://git.example.com/example/service.git"}, http.StatusOK, &repo)
	path := "/projects/demo/repositories/" + repo.ID + "/branches"
	var before, first, next branchInventoryResponse
	f.request(t, "GET", path, f.token, nil, http.StatusOK, &before)
	if before.Version != 0 || before.DefaultBranch != "" || before.Branches == nil || len(before.Branches) != 0 {
		t.Fatalf("unobserved inventory returned %+v", before)
	}
	a, b, c := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	branch := func(name, sha string) map[string]string { return map[string]string{"name": name, "commit": sha} }
	change := map[string]any{"project": "demo", "repository_id": repo.ID, "expected_version": 0,
		"default_branch": "trunk", "branches": []map[string]string{branch("trunk", a), branch("feature/payments", b), branch("release/v1", a)}}
	f.request(t, "POST", "/repositories/branches/sync", f.token, change, http.StatusForbidden, nil)
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, change, http.StatusOK, &first)
	if first.Version != 1 || first.DefaultBranch != "trunk" || len(first.Branches) != 3 ||
		first.Branches[0].Name != "feature/payments" || first.Branches[2].Commit != a {
		t.Fatalf("unexpected first observation %+v", first)
	}

	change["branches"] = []map[string]string{branch("release/v1", a), branch("trunk", a), branch("feature/payments", b)}
	change["expected_version"] = 1
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, change, http.StatusOK, &next)
	if next.Version != 2 || !slices.Equal(first.Branches, next.Branches) {
		t.Fatalf("a new observation must fence older collectors even when its refs are identical: %+v", next)
	}
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, change, http.StatusConflict, nil)
	change["expected_version"] = 2
	change["default_branch"] = "main"
	change["branches"] = []map[string]string{branch("strategy/rewrite", a)}
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, change, http.StatusBadRequest, nil)
	change["branches"] = []map[string]string{branch("main", c), branch("main", a)}
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, change, http.StatusBadRequest, nil)

	change["branches"] = []map[string]string{branch("main", c), branch("feature/payments", a)}
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, change, http.StatusOK, &next)
	if next.Version != 3 || next.DefaultBranch != "main" || len(next.Branches) != 2 ||
		next.Branches[0].Commit != a || next.Branches[1].Commit != c {
		t.Fatalf("rename, deletion, and rewritten head must publish together, got %+v", next)
	}
	change["default_branch"] = "trunk"
	change["branches"] = []map[string]string{branch("trunk", a)}
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, change, http.StatusConflict, nil)
	delete(change, "expected_version")
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, change, http.StatusBadRequest, nil)
	f.request(t, "GET", path, f.token, nil, http.StatusOK, &next)
	if next.Version != 3 || next.DefaultBranch != "main" || len(next.Branches) != 2 {
		t.Fatalf("rejected update replaced branch inventory: %+v", next)
	}

	var other hub.IssuedAgent
	f.request(t, "POST", "/projects", dispatchOwner, hub.Project{ID: "other"}, http.StatusOK, nil)
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "other", Name: "Other", Scope: "read"}, http.StatusOK, &other)
	f.request(t, "GET", path, other.Token, nil, http.StatusForbidden, nil)
	mcpServer := httptest.NewServer(f.server)
	t.Cleanup(mcpServer.Close)
	client := connect(t, mcpServer.URL, f.token)
	names := []string{}
	for item, err := range client.Tools(t.Context(), nil) {
		requireNoError(t, err)
		names = append(names, item.Name)
	}
	if !slices.Contains(names, "list_repo_branches") || slices.Contains(names, "sync_repo_branches") {
		t.Fatalf("unexpected branch tool visibility %v", names)
	}
	list, err := call[branchInventoryResponse](t.Context(), client, "list_repo_branches", map[string]string{"project": "demo", "repository_id": repo.ID})
	requireNoError(t, err)
	if list.Version != 3 || list.DefaultBranch != next.DefaultBranch || !slices.Equal(list.Branches, next.Branches) {
		t.Fatalf("REST and MCP inventory differ: %+v and %+v", next, list)
	}
}
