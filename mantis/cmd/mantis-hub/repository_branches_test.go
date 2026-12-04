package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
)

func TestRepositoryBranchSync_UsesRemoteRefsAndRetainsInventoryOnFailure(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	bare := filepath.Join(root, "remote.git")
	workspace := filepath.Join(root, "checkout")
	git := func(args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(ctx, "git", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("prepare Git test repository: %v\n%s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q", "--bare", "--initial-branch=trunk", bare)
	git("init", "-q", "--initial-branch=trunk", workspace)
	commit := func(message string) string {
		t.Helper()
		git("-C", workspace, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.com",
			"-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", message)
		return git("-C", workspace, "rev-parse", "HEAD")
	}
	trunk := commit("base")
	git("-C", workspace, "branch", "release/v1")
	git("-C", workspace, "switch", "-qc", "feature/payments")
	payments := commit("payment")
	git("-C", workspace, "push", "-q", bare, "trunk", "release/v1", "feature/payments")
	git("--git-dir="+bare, "update-ref", "refs/tags/refs/heads/not-a-branch", trunk)
	git("-C", workspace, "branch", "local-only")
	git("-C", workspace, "remote", "add", "origin", "git@fixture.example:team/app.git")
	git("-C", workspace, "remote", "add", "unrelated", "git@fixture.example:team/other.git")
	// Route only the network transport to a real local Git upload-pack. The
	// Git protocol, ref advertisement and CLI behavior are otherwise real.
	transport := filepath.Join(root, "fixture-ssh")
	if err := os.WriteFile(transport, []byte("#!/bin/sh\nexec git upload-pack "+shellQuoteFixture(bare)+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	git("-C", workspace, "config", "--local", "ssh.variant", "simple")
	git("-C", workspace, "config", "--local", "core.sshCommand", shellQuoteFixture(transport))

	store, err := hub.Open(filepath.Join(root, "hub.db"), hub.Options{})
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
	const ownerKey = "test-owner-token-for-branch-observation"
	owner, err := store.Authenticate(ctx, ownerKey, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	binding, err := store.LinkRepository(ctx, owner, hub.RepositoryInput{Project: "demo", Remote: "https://fixture.example/team/app.git"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	var publications atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != hub.APIPrefix+"/repositories/branches/sync" || publications.Add(1) != 1 {
			handler.ServeHTTP(w, r)
			return
		}
		committed := httptest.NewRecorder()
		handler.ServeHTTP(committed, r)
		if committed.Code != http.StatusOK {
			t.Errorf("first publication did not commit: %d %s", committed.Code, committed.Body.String())
			w.WriteHeader(committed.Code)
			return
		}
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("disconnect after commit: %v", err)
			return
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close first publication connection: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("MANTIS_TOKEN", ownerKey)
	ref := hub.RepositoryRef{Project: binding.Project, RepositoryID: binding.ID}
	sync := func(remote string) (hub.BranchInventory, error) {
		err := command(ctx, "sync-branches", []string{"-url", server.URL, "-project", binding.Project,
			"-repository", binding.ID, "-dir", workspace, "-git-remote", remote})
		if err != nil {
			return hub.BranchInventory{}, err
		}
		return store.ListRepositoryBranches(ctx, owner, ref)
	}
	if _, err := sync("unrelated"); err == nil {
		t.Fatal("CLI accepted the wrong Git remote")
	}

	observation, err := sync("origin")
	if err != nil {
		t.Fatal(err)
	}
	if publications.Load() != 2 {
		t.Fatalf("expected one retry after the response was lost, got %d publications", publications.Load())
	}
	if observation.Version != 1 || observation.DefaultBranch != "trunk" || len(observation.Branches) != 3 ||
		observation.Branches[0] != (hub.RepositoryBranch{Name: "feature/payments", Commit: payments}) ||
		observation.Branches[2] != (hub.RepositoryBranch{Name: "trunk", Commit: trunk}) {
		t.Fatalf("git observation missed a remote branch or included local-only refs: %+v", observation)
	}

	git("-C", workspace, "push", "-q", bare, "local-only")
	published, err := sync("origin")
	if err != nil {
		t.Fatal(err)
	}
	if published.Version != 2 || published.DefaultBranch != "trunk" || len(published.Branches) != 4 ||
		published.Branches[1] != (hub.RepositoryBranch{Name: "local-only", Commit: payments}) {
		t.Fatalf("newly pushed branch is missing from shared inventory: %+v", published)
	}

	git("--git-dir="+bare, "update-ref", "refs/heads/feature/payments", trunk)
	git("--git-dir="+bare, "update-ref", "refs/heads/release/current", payments)
	git("--git-dir="+bare, "symbolic-ref", "HEAD", "refs/heads/release/current")
	git("--git-dir="+bare, "update-ref", "-d", "refs/heads/release/v1")
	next, err := sync("origin")
	if err != nil {
		t.Fatal(err)
	}
	if next.Version != 3 || next.DefaultBranch != "release/current" || len(next.Branches) != 4 ||
		next.Branches[0].Commit != trunk || next.Branches[2] != (hub.RepositoryBranch{Name: "release/current", Commit: payments}) {
		t.Fatalf("changed remote refs not reflected atomically: %+v", next)
	}

	if err := os.Remove(transport); err != nil {
		t.Fatal(err)
	}
	if _, err := sync("origin"); err == nil {
		t.Fatal("CLI accepted a failed Git advertisement")
	}
	unchanged, err := store.ListRepositoryBranches(ctx, owner, ref)
	if err != nil || unchanged.Version != next.Version || len(unchanged.Branches) != len(next.Branches) {
		t.Fatalf("failed Git read modified branch inventory: %+v %v", unchanged, err)
	}
}

func shellQuoteFixture(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}
