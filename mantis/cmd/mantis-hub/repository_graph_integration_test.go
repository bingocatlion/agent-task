//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

func TestIndexGraph_PublishesActualGraphFromPinnedGitCommit(t *testing.T) {
	if _, err := exec.LookPath("codegraph"); err != nil {
		t.Skip("CodeGraph 1.5.0 is required for this external indexer test")
	}
	ctx := t.Context()
	tmp := t.TempDir()
	checkout := filepath.Join(tmp, "checkout")
	if err := os.Mkdir(checkout, 0700); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := checkoutGitCommand(ctx, checkout, args...)
		cmd.Env = append(cmd.Env, "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("set up Git graph fixture: %v\n%s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(checkout, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git("init", "-q", "--initial-branch=trunk")
	git("remote", "add", "origin", "git@fixture.example:team/graph.git")
	write("go.mod", "module example.invalid/payment\n\ngo 1.26\n")
	const mainSource = "package payment\n\nfunc Refund() bool { return CheckLedger() }\nfunc CheckLedger() bool { return true }\n"
	write("main.go", mainSource)
	git("add", "go.mod", "main.go")
	git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com", "-c", "commit.gpgsign=false", "commit", "-qm", "main")
	commit := git("rev-parse", "HEAD")
	git("switch", "-qc", "feature/refund")
	write("main.go", strings.ReplaceAll(mainSource, "CheckLedger", "CheckNewLedger"))
	git("add", "main.go")
	git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com", "-c", "commit.gpgsign=false", "commit", "-qm", "feature")
	feature := git("rev-parse", "HEAD")
	dirty := "package payment\nfunc DirtyCheckout() {}\n"
	write("main.go", dirty)

	path := filepath.Join(tmp, "hub.sqlite")
	store, err := hub.Open(path, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "test-graph-owner-credential-for-integration"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	binding, err := store.LinkRepository(ctx, owner, hub.RepositoryInput{Project: "demo", Remote: "https://fixture.example/team/graph.git"})
	if err != nil {
		t.Fatal(err)
	}
	ref := hub.RepositoryRef{Project: binding.Project, RepositoryID: binding.ID}
	initial := int64(0)
	if _, err := store.SyncRepositoryBranches(ctx, owner, hub.BranchObservation{
		RepositoryRef: ref, ExpectedVersion: &initial, DefaultBranch: "trunk",
		Branches: []hub.RepositoryBranch{{Name: "trunk", Commit: commit}, {Name: "feature/refund", Commit: feature}, {Name: "review", Commit: commit}},
	}); err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, token)
	if err != nil {
		t.Fatal(err)
	}
	var publishAttempts, prepareAttempts, failureAttempts atomic.Int32
	var prepareInput, publishInput, failureInput, originalPublishPath atomic.Value
	var replayHistorical atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var faulty string
		switch {
		case r.Method == http.MethodPost && r.URL.Path == hub.APIPrefix+"/graphs/builds":
			attempt := prepareAttempts.Add(1)
			if attempt <= 2 || replayHistorical.Load() {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read graph preparation request: %v", err)
					return
				}
				_ = r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(body))
				var input hub.GraphBuildInput
				if err := json.Unmarshal(body, &input); err != nil || input.RequestID == "" {
					t.Errorf("graph preparation requires a stable request ID: %v", err)
				}
				if attempt == 1 {
					prepareInput.Store(string(body))
				} else if prepareInput.Load() != string(body) {
					t.Error("CLI changed the graph preparation request on retry")
				}
			}
			if attempt == 1 {
				faulty = "wrong preparation"
			} else if attempt == 3 {
				faulty = "disconnect"
			}
		case strings.HasSuffix(r.URL.Path, "/publish"):
			attempt := publishAttempts.Add(1)
			if attempt <= 2 {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read graph publication request: %v", err)
					return
				}
				_ = r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(body))
				if attempt == 1 {
					publishInput.Store(string(body))
				} else if publishInput.Load() != string(body) {
					t.Error("CLI changed the graph publication body on retry")
				}
			}
			if attempt == 1 {
				faulty = "empty publication"
				originalPublishPath.Store(r.URL.Path)
			} else if attempt == 3 {
				faulty = "disconnect"
			}
			if (attempt == 2 || replayHistorical.Load()) && originalPublishPath.Load() != r.URL.Path {
				t.Error("historical replay prepared a different build")
			}
		case strings.HasSuffix(r.URL.Path, "/fail"):
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read graph failure request: %v", err)
				return
			}
			_ = r.Body.Close()
			r.Body = io.NopCloser(bytes.NewReader(body))
			if failureAttempts.Add(1) == 1 {
				failureInput.Store(string(body))
				faulty = "empty graph receipt"
			} else if failureInput.Load() != string(body) {
				t.Error("CLI changed the graph failure request on retry")
			}
		}
		if faulty == "" {
			handler.ServeHTTP(w, r)
			return
		}
		committed := httptest.NewRecorder()
		handler.ServeHTTP(committed, r)
		if committed.Code != http.StatusOK {
			t.Errorf("the initial graph write did not commit: %d %s", committed.Code, committed.Body.String())
			w.WriteHeader(committed.Code)
			return
		}
		switch faulty {
		case "wrong preparation":
			var original hub.GraphBuild
			if err := json.Unmarshal(committed.Body.Bytes(), &original); err != nil {
				t.Errorf("decode original graph preparation: %v", err)
				return
			}
			original.Commit, original.State, original.SnapshotID = feature, "ready", "different-snapshot"
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(original)
			return
		case "empty publication", "empty graph receipt":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{}`)
			return
		}
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("disconnect graph request after commit: %v", err)
			return
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close graph write connection: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("MANTIS_TOKEN", token)
	run := func(branch string, options ...string) hub.GraphStatus {
		t.Helper()
		args := []string{"-url", server.URL, "-project", "demo", "-repository", binding.ID, "-dir", checkout, "-branch", branch}
		if err := command(ctx, "index-graph", append(args, options...)); err != nil {
			t.Fatal(err)
		}
		status, err := store.RepositoryGraphStatus(ctx, owner, hub.GraphStatusInput{RepositoryRef: ref, Branch: branch})
		if err != nil || status.Snapshot == nil || status.State != "ready" {
			t.Fatalf("missing built graph for %q: %+v %v", branch, status, err)
		}
		return status
	}
	expectCall := func(status hub.GraphStatus, target string) {
		t.Helper()
		query := hub.GraphQueryInput{RepositoryRef: ref, Scope: "branch", Branch: status.Branch,
			Symbol: "Refund", Direction: "outgoing", EdgeKind: "calls", Depth: 1}
		graph, err := store.QueryRepositoryGraph(ctx, owner, query)
		if err != nil || graph.Status.Snapshot == nil || graph.Status.Snapshot.ID != status.Snapshot.ID {
			t.Fatalf("cannot query the encrypted artifact for %q: %v", status.Branch, err)
		}
		query.Symbol = "DirtyCheckout"
		dirty, err := store.QueryRepositoryGraph(ctx, owner, query)
		if err != nil || len(dirty.Nodes) != 0 {
			t.Fatalf("dirty checkout entered the committed branch graph: %v", err)
		}
		names := map[string]string{}
		for _, n := range graph.Nodes {
			names[n.ID] = n.Name
		}
		for _, edge := range graph.Edges {
			if edge.Kind == "calls" && names[edge.Source] == "Refund" && names[edge.Target] == target {
				return
			}
		}
		t.Fatalf("expected Refund -> %s in actual CodeGraph artifact, got %+v", target, graph)
	}
	main := run("")
	if prepareAttempts.Load() != 2 || publishAttempts.Load() != 2 {
		t.Fatalf("expected one retry per graph write, prepare=%d publish=%d", prepareAttempts.Load(), publishAttempts.Load())
	}
	expectCall(main, "CheckLedger")
	if main.Snapshot.Commit != commit || main.Snapshot.Coverage.Files != 1 {
		t.Fatalf("unexpected default index %+v", main.Snapshot)
	}
	events, err := store.Events(ctx, owner, ref.Project, 0)
	counts := make(map[string]int)
	for _, event := range events.Items {
		counts[event.Kind]++
	}
	if err != nil || counts[storage.GraphBuildPreparedEvent] != 1 || counts[storage.GraphPublicationEvent] != 1 {
		t.Fatalf("reconciled graph commands did not publish exactly one event each: %v, %v", counts, err)
	}
	t.Log("Wrong-commit preparation and empty publication replies recovered using the same inputs, with one event per command")
	reader, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Graph reader", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	featureQuery := hub.GraphQueryInput{RepositoryRef: ref, Scope: "branch", Branch: "feature/refund", Symbol: "Refund", Direction: "outgoing", EdgeKind: "calls", Depth: 1}
	pending := queryGraphMCP(t, server.URL, reader.Token, featureQuery)
	if pending.Status.State != "pending" || pending.Status.RemoteHead != feature || pending.Status.Snapshot != nil || len(pending.Nodes) != 0 {
		t.Fatalf("unindexed development branch unexpectedly returned graph data: %+v", pending)
	}
	baselineQuery := featureQuery
	baselineQuery.Scope, baselineQuery.Branch = "default", ""
	baseline := queryGraphMCP(t, server.URL, reader.Token, baselineQuery)
	if baseline.Status.Branch != "trunk" || baseline.Status.Stale || baseline.Status.Snapshot == nil || baseline.Status.Snapshot.Commit != commit ||
		len(baseline.Nodes) != 2 || len(baseline.Edges) != 1 || baseline.Nodes[1].Name != "CheckLedger" {
		t.Fatalf("default graph was unavailable before indexing the development branch: %+v", baseline)
	}
	dev := run("feature/refund")
	if prepareAttempts.Load() != 4 || publishAttempts.Load() != 4 {
		t.Fatalf("expected one retry after each committed disconnect, prepare=%d publish=%d", prepareAttempts.Load(), publishAttempts.Load())
	}
	expectCall(dev, "CheckNewLedger")
	if dev.Snapshot.Commit != feature || dev.Snapshot.ID == main.Snapshot.ID {
		t.Fatalf("development branch resolved the wrong artifact %+v", dev.Snapshot)
	}
	for _, tc := range []struct{ scope, branch, oid, callee string }{
		{"default", "", commit, "CheckLedger"},
		{"branch", "feature/refund", feature, "CheckNewLedger"},
		{"commit", "", commit, "CheckLedger"},
	} {
		in := hub.GraphQueryInput{RepositoryRef: ref, Scope: tc.scope, Branch: tc.branch, Symbol: "Refund", Direction: "outgoing", EdgeKind: "calls", Depth: 1}
		if tc.scope == "commit" {
			in.Commit = tc.oid
		}
		result := queryGraphMCP(t, server.URL, reader.Token, in)
		if result.Status.Snapshot == nil || result.Status.Snapshot.Commit != tc.oid || len(result.Nodes) != 2 ||
			len(result.Edges) != 1 || result.Nodes[1].Name != tc.callee {
			t.Fatalf("actual branch query did not return the exact call edge: %+v", result)
		}
	}
	if reused := run("review"); reused.Snapshot.ID != main.Snapshot.ID {
		t.Fatal("identical commit/catalog profile did not reuse the ready snapshot")
	}
	failureProfile := main.Snapshot.Profile
	failureProfile.IndexConfigSHA256 = strings.Repeat("a", 64)
	failing, err := store.PrepareGraphBuild(ctx, owner, hub.GraphBuildInput{
		RepositoryRef: ref, Branch: "review", ExpectedCommit: commit, Profile: failureProfile,
	})
	if err != nil || failing.State != "building" {
		t.Fatalf("prepare independent failure fixture: %v", err)
	}
	client, err := newClient(server.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	failingPath := "/projects/" + ref.Project + "/repositories/" + ref.RepositoryID + "/graphs/builds/" + failing.ID
	if err := reportGraphFailure(ctx, client, failingPath, failing, "indexer_failed"); err != nil || failureAttempts.Load() != 2 {
		t.Fatalf("empty failure response did not recover the original result: attempts=%d, %v", failureAttempts.Load(), err)
	}
	failure, err := store.RepositoryGraphStatus(ctx, owner, hub.GraphStatusInput{RepositoryRef: ref, Branch: "review"})
	if err != nil || failure.State != "failed" || failure.FailureCode != "indexer_failed" {
		t.Fatalf("missing the original failure status after retry: %v, %v", failure, err)
	}
	events, err = store.Events(ctx, owner, ref.Project, 0)
	if err != nil {
		t.Fatal(err)
	}
	failures := 0
	for _, event := range events.Items {
		if event.Kind == storage.GraphBuildFailedEvent {
			failures++
		}
	}
	if failures != 1 {
		t.Fatalf("expected one failed-build event, got %d", failures)
	}
	t.Log("Empty failure reply recovered the original failed build and one event")
	// The updater only has the original Git object store. Put a newer head in
	// a second repository so the watch cycle must fetch it to the scratch clone.
	remoteBare, publisher := filepath.Join(tmp, "remote.git"), filepath.Join(tmp, "publisher")
	git("clone", "--quiet", "--bare", "--no-local", "--", checkout, remoteBare)
	git("--git-dir="+remoteBare, "symbolic-ref", "HEAD", "refs/heads/trunk")
	git("clone", "--quiet", "--no-local", "--", remoteBare, publisher)
	git("-C", publisher, "switch", "-q", "trunk")
	updated := strings.ReplaceAll(mainSource, "CheckLedger", "CheckPublishedLedger")
	if err := os.WriteFile(filepath.Join(publisher, "main.go"), []byte(updated), 0600); err != nil {
		t.Fatal(err)
	}
	git("-C", publisher, "add", "main.go")
	git("-C", publisher, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.com", "-c", "commit.gpgsign=false", "commit", "-qm", "advance default")
	latest := git("-C", publisher, "rev-parse", "HEAD")
	git("-C", publisher, "push", "--quiet", "origin", "trunk")
	transport := filepath.Join(tmp, "ssh-bin")
	if err := os.Mkdir(transport, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(transport, "ssh"), []byte("#!/bin/sh\nexec git upload-pack "+shellQuoteFixture(remoteBare)+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", transport+string(os.PathListSeparator)+os.Getenv("PATH"))
	watchCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		stopped <- command(watchCtx, "sync-branches", []string{"-url", server.URL, "-project", "demo", "-repository", binding.ID,
			"-dir", checkout, "-index-default", "-watch", "50ms"})
	}()
	for {
		status, err := store.RepositoryGraphStatus(watchCtx, owner, hub.GraphStatusInput{RepositoryRef: ref})
		if err == nil && status.State == "ready" && status.Snapshot != nil && status.Snapshot.Commit == latest {
			expectCall(status, "CheckPublishedLedger")
			cancel()
			if err := <-stopped; !errors.Is(err, context.Canceled) {
				t.Fatalf("default graph watcher did not cancel cleanly: %v", err)
			}
			break
		}
		select {
		case err := <-stopped:
			t.Fatalf("default graph watcher stopped before indexing the remote head: %v", err)
		case <-watchCtx.Done():
			t.Fatalf("default graph watcher did not index the remote head: %+v %v", status, err)
		case <-time.After(40 * time.Millisecond):
		}
	}
	var original hub.GraphBuildInput
	if err := json.Unmarshal([]byte(prepareInput.Load().(string)), &original); err != nil {
		t.Fatal(err)
	}
	beforeReplay := prepareAttempts.Load()
	replayHistorical.Store(true)
	current := run("trunk", "-graph-commit", original.ExpectedCommit, "-graph-request-id", original.RequestID)
	replayHistorical.Store(false)
	if prepareAttempts.Load() != beforeReplay+1 {
		t.Fatal("expected one explicit replay of the historical graph preparation")
	}
	if current.RemoteHead != latest || current.Snapshot.Commit != latest {
		t.Fatalf("reconciling the old preparation moved the default graph off the new branch head: %+v", current)
	}
	err = command(ctx, "index-graph", []string{"-url", server.URL, "-project", "demo", "-repository", binding.ID,
		"-dir", checkout, "-branch", "trunk", "-graph-commit", latest, "-graph-request-id", original.RequestID})
	var conflict *hub.Fault
	if !errors.As(err, &conflict) || conflict.Code != "CONFLICT" {
		t.Fatalf("reusing the original request ID with a new commit should conflict: %v", err)
	}
	for _, lookup := range []struct {
		input                  hub.GraphQueryInput
		branch, commit, callee string
	}{
		{baselineQuery, "trunk", latest, "CheckPublishedLedger"},
		{featureQuery, "feature/refund", feature, "CheckNewLedger"},
		{hub.GraphQueryInput{RepositoryRef: ref, Scope: "commit", Commit: commit, Symbol: "Refund",
			Direction: "outgoing", EdgeKind: "calls", Depth: 1}, "", commit, "CheckLedger"},
	} {
		result := queryGraphMCP(t, server.URL, reader.Token, lookup.input)
		if result.Status.Branch != lookup.branch || result.Status.Stale || result.Status.Snapshot == nil ||
			result.Status.Snapshot.Commit != lookup.commit || len(result.Nodes) != 2 ||
			len(result.Edges) != 1 || result.Nodes[1].Name != lookup.callee {
			t.Fatalf("after default graph refresh, scope %q returned the wrong graph: %+v", lookup.input.Scope, result)
		}
	}
	if _, err := checkoutGit(ctx, checkout, "cat-file", "-e", latest+"^{commit}"); err == nil {
		t.Fatal("remote-only commit was fetched into the operator's original Git object store")
	}
	native, err := os.ReadFile(filepath.Join(checkout, "main.go"))
	if err != nil || string(native) != dirty || git("branch", "--show-current") != "feature/refund" {
		t.Fatal("index command modified the user's working tree")
	}
	if _, err := os.Stat(filepath.Join(checkout, ".codegraph")); !os.IsNotExist(err) {
		t.Fatal("the user's worktree acquired a CodeGraph index")
	}
}

func queryGraphMCP(t *testing.T, addr, token string, in hub.GraphQueryInput) hub.GraphQueryResult {
	t.Helper()
	data, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "query_repo_graph", "arguments": in}})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, addr+"/mcp", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var envelope struct {
		Result struct {
			Reply struct{ Data hub.GraphQueryResult } `json:"structuredContent"`
			Error bool                                `json:"isError"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil || resp.StatusCode != http.StatusOK || envelope.Result.Error {
		t.Fatalf("graph MCP query returned HTTP %d: %v", resp.StatusCode, err)
	}
	return envelope.Result.Reply.Data
}
