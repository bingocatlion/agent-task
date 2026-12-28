package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/gitwork"
)

func TestPrepareRepositoryRetainsCreatedWorkBranch(t *testing.T) {
	remote := bareRemoteWithBaseline(t)
	workspace := t.TempDir()
	ctx := t.Context()
	requested := &domain.RunnerRepository{
		RepositoryID: "repo", CloneURL: remote, Ref: "master",
		WorkBranch: "feature/resume", CreateNewWorkBranch: true,
	}
	prepare := func() error { return checkoutRepositoryForPreparation(ctx, workspace, requested, true) }
	if err := prepare(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(workspace, "progress.md")
	if err := os.WriteFile(file, []byte("checkpoint\n"), 0600); err != nil {
		t.Fatal(err)
	}
	runGitT(t, workspace, "add", "progress.md")
	runGitT(t, workspace, "-c", "user.name=fixture", "-c", "user.email=fixture@example.test", "commit", "-qm", "checkpoint")
	wantHead := runGitT(t, workspace, "rev-parse", "HEAD")
	runGitT(t, workspace, "push", "-q", "origin", requested.WorkBranch)
	for _, checkedOut := range []string{requested.WorkBranch, "master"} {
		t.Run(checkedOut, func(t *testing.T) {
			runGitT(t, workspace, "checkout", "-q", checkedOut)
			if err := prepare(); err != nil {
				t.Fatal(err)
			}
			if branch := runGitT(t, workspace, "branch", "--show-current"); branch != requested.WorkBranch {
				t.Fatalf("preparation switched to %q, want %q", branch, requested.WorkBranch)
			}
			if head := runGitT(t, workspace, "rev-parse", "HEAD"); head != wantHead {
				t.Fatalf("preparation replaced the local checkpoint: %s, want %s", head, wantHead)
			}
		})
	}

	runGitT(t, workspace, "checkout", "-q", "master")
	runGitT(t, workspace, "branch", "-D", requested.WorkBranch)
	if err := prepare(); !errors.Is(err, gitwork.ErrWorkBranchExists) {
		t.Fatalf("remote branch was accepted after its local ref disappeared: %v", err)
	}
	if branch := runGitT(t, workspace, "branch", "--show-current"); branch != "master" {
		t.Fatalf("rejected preparation changed the checkout to %q", branch)
	}

	wantBase := advanceCheckoutRemote(t, remote)
	runGitT(t, workspace, "fetch", "-q", "origin", "master")
	requested.WorkBranch = "feature/fresh"
	if err := prepare(); err != nil {
		t.Fatal(err)
	}
	if head := runGitT(t, workspace, "rev-parse", "HEAD"); head != wantBase {
		t.Fatalf("fresh work branch did not start from the requested remote base: %s, want %s", head, wantBase)
	}
}

func TestCloneRepositoryCreatesOnlyNewWorkBranch(t *testing.T) {
	remote := bareRemoteWithBaseline(t)
	repo := &domain.RunnerRepository{RepositoryID: "repo", CloneURL: remote, Ref: "master", WorkBranch: "feature/caller", CreateNewWorkBranch: true}
	workspace := t.TempDir()
	if err := cloneRepository(context.Background(), workspace, repo); err != nil {
		t.Fatalf("create new work branch: %v", err)
	}
	if branch := runGitT(t, workspace, "branch", "--show-current"); branch != "feature/caller" {
		t.Fatalf("work branch = %q", branch)
	}
	// Publish it, then ask for the same name as a new branch: the runner must
	// refuse instead of attaching to the branch it just pushed.
	runGitT(t, workspace, "push", "-q", "origin", "feature/caller")
	taken := &domain.RunnerRepository{RepositoryID: "repo", CloneURL: remote, Ref: "master", WorkBranch: "feature/caller", CreateNewWorkBranch: true}
	if err := cloneRepository(context.Background(), t.TempDir(), taken); err == nil || !strings.Contains(err.Error(), "已存在") {
		t.Fatalf("existing remote branch accepted as new: %v", err)
	}
}

// The runner uses its cache and produces an independent checkout. A branch
// the repository lacks still fails after the direct clone fallback.
func TestCloneRepositoryStartsFromRepositoryCache(t *testing.T) {
	remote := bareRemoteWithBaseline(t)
	root := t.TempDir()
	ctx := gitwork.WithRepositoryCache(context.Background(), root)
	repo := &domain.RunnerRepository{RepositoryID: "repo", CloneURL: remote, Ref: "master", WorkBranch: "feature/cached", CreateNewWorkBranch: true}
	workspace := t.TempDir()
	if err := cloneRepository(ctx, workspace, repo); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "repo.git", "objects")); err != nil {
		t.Fatalf("host cache was not used: %v", err)
	}
	if _, err := os.Stat(filepath.Join(workspace, ".git", "objects", "info", "alternates")); !os.IsNotExist(err) {
		t.Fatalf("checkout depends on the host cache: %v", err)
	}
	if origin := runGitT(t, workspace, "remote", "get-url", "origin"); origin != remote {
		t.Fatalf("origin = %q, want %q", origin, remote)
	}
	if branch := runGitT(t, workspace, "branch", "--show-current"); branch != "feature/cached" {
		t.Fatalf("work branch = %q", branch)
	}
	missing := &domain.RunnerRepository{RepositoryID: "repo", CloneURL: remote, Ref: "no-such-branch"}
	if err := cloneRepository(ctx, t.TempDir(), missing); err == nil {
		t.Fatal("missing branch cloned")
	}
}
