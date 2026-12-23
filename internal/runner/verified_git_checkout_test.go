// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestVerifiedRunnerCheckoutResumesOnlyTheFrozenWorkspace(t *testing.T) {
	workspace, repo, inv := verifiedRunnerCheckoutFixture(t)
	base := runGitT(t, repo, "rev-parse", "HEAD")
	runGitT(t, repo, "checkout", "-qb", "agent/fix")
	if err := os.WriteFile(filepath.Join(repo, "agent.txt"), []byte("original agent commit\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitT(t, repo, "add", "agent.txt")
	runGitT(t, repo, "commit", "-qm", "original agent commit")
	localCommit := runGitT(t, repo, "rev-parse", "HEAD")

	t.Run("detached checkout stays at the recorded base", func(t *testing.T) {
		runGitT(t, repo, "checkout", "--detach", "-q", base)
		if err := checkoutInvocationRepositories(t.Context(), workspace, &inv, true); err != nil {
			t.Fatalf("resume the frozen read-only checkout: %v", err)
		}
		runGitT(t, repo, "checkout", "--detach", "-q", localCommit)
		if err := checkoutInvocationRepositories(t.Context(), workspace, &inv, true); err == nil ||
			!strings.Contains(err.Error(), "read-only workspace is not at the frozen base checkout") {
			t.Fatalf("read-only resume accepted a different detached commit: %v", err)
		}
		if got := runGitT(t, repo, "rev-parse", "HEAD"); got != localCommit {
			t.Fatal("rejected resume replaced the existing checkout")
		}
	})

	t.Run("pinned work branch retains the original agent changes", func(t *testing.T) {
		inv.Repositories[0].WorkBranch = "agent/fix"
		runGitT(t, repo, "checkout", "-q", "agent/fix")
		path := filepath.Join(repo, "agent.txt")
		const pending = "original agent uncommitted changes\n"
		if err := os.WriteFile(path, []byte(pending), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := checkoutInvocationRepositories(t.Context(), workspace, &inv, true); err != nil {
			t.Fatalf("resume the frozen writable checkout: %v", err)
		}
		if got := runGitT(t, repo, "rev-parse", "HEAD"); got != localCommit {
			t.Fatal("resume discarded the original agent commit")
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != pending {
			t.Fatalf("resume discarded the original agent changes: %v", err)
		}
		inv.Repositories[0].WorkBranch = "agent/another-task"
		if err := checkoutInvocationRepositories(t.Context(), workspace, &inv); err == nil ||
			!strings.Contains(err.Error(), "repository workspace is on a different branch") {
			t.Fatalf("resume accepted the workspace of a different task branch: %v", err)
		}
		if got := runGitT(t, repo, "branch", "--show-current"); got != "agent/fix" {
			t.Fatal("rejected resume switched the existing branch")
		}
	})
}

func TestVerifiedRunnerCheckoutRequiresCurrentOriginAuthorityOnResume(t *testing.T) {
	workspace, repo, inv := verifiedRunnerCheckoutFixture(t)
	runGitT(t, repo, "checkout", "--detach", "-q", "HEAD")
	if err := checkoutInvocationRepositories(t.Context(), workspace, &inv); err != nil {
		t.Fatalf("resume the authorized checkout: %v", err)
	}
	for _, test := range []struct {
		name   string
		change func(*domain.RunnerInvocation)
	}{
		{"revoked origin grant", func(candidate *domain.RunnerInvocation) { candidate.GitHTTPSOrigins = nil }},
		{"credential scoped to another origin", func(candidate *domain.RunnerInvocation) {
			candidate.GitHTTPCredentials = map[string]domain.GitHTTPExecutionCredential{
				"git.example.invalid": {GitHTTPCredential: domain.GitHTTPCredential{Host: "different.example.invalid"}, Token: "fixture-token"},
			}
		}},
		{"managed credential not authorized for frozen checkout", func(candidate *domain.RunnerInvocation) {
			candidate.GitHTTPCredentials = map[string]domain.GitHTTPExecutionCredential{
				"git.example.invalid": {GitHTTPCredential: domain.GitHTTPCredential{Host: "git.example.invalid", Managed: true}, Token: "fixture-token"},
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := inv
			test.change(&candidate)
			if err := checkoutInvocationRepositories(t.Context(), workspace, &candidate); err == nil ||
				!strings.Contains(err.Error(), "missing exact HTTPS origin authorization or mismatched credential") {
				t.Fatalf("resume ignored the invocation's current origin authority: %v", err)
			}
		})
	}
	runGitT(t, repo, "remote", "set-url", "origin", "https://git.example.invalid/fixture/different.git")
	if err := checkoutInvocationRepositories(t.Context(), workspace, &inv); err == nil ||
		!strings.Contains(err.Error(), "repository workspace does not match its frozen HTTPS origin") {
		t.Fatalf("resume accepted a different repository at the same origin: %v", err)
	}
}

func verifiedRunnerCheckoutFixture(t *testing.T) (string, string, domain.RunnerInvocation) {
	t.Helper()
	workspace := t.TempDir()
	repository := domain.RunnerRepository{
		RepositoryID: "fixture-repository", Dir: "project", Ref: "main",
		CloneURL: "https://git.example.invalid/fixture/project.git",
	}
	repo := filepath.Join(workspace, repository.Dir)
	if err := os.Mkdir(repo, 0o700); err != nil {
		t.Fatal(err)
	}
	runGitT(t, repo, "init", "-q", "-b", repository.Ref)
	runGitT(t, repo, "config", "user.name", "Runner Test")
	runGitT(t, repo, "config", "user.email", "runner@example.invalid")
	runGitT(t, repo, "config", "commit.gpgsign", "false")
	runGitT(t, repo, "config", "core.hooksPath", os.DevNull)
	runGitT(t, repo, "commit", "--allow-empty", "-qm", "frozen base")
	runGitT(t, repo, "remote", "add", "origin", repository.CloneURL)
	runGitT(t, repo, "update-ref", "refs/remotes/origin/"+repository.Ref, "HEAD")
	return workspace, repo, domain.RunnerInvocation{
		VerifiedGitHTTPS: true,
		Repositories:     []domain.RunnerRepository{repository},
		GitHTTPSOrigins:  map[string][]string{"git.example.invalid": {"192.0.2.10"}},
	}
}
