// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/gitwork"
)

func checkoutVerifiedInvocationRepositories(ctx context.Context, workspace string, inv *domain.RunnerInvocation) error {
	if len(inv.Repositories) == 0 || inv.Repository != nil || inv.RepositoryPreparationFallback || len(inv.GitSSHKeys) > 0 {
		return errors.New("invalid verified HTTPS checkout invocation")
	}
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return err
	}
	defer root.Close()
	ctx = gitwork.WithVerifiedCheckoutEnvironment(ctx)
	for _, repository := range inv.Repositories {
		if err := checkoutVerifiedRepository(ctx, root, repository, inv); err != nil {
			return fmt.Errorf("verify repository %s: %w", repository.RepositoryID, err)
		}
	}
	return nil
}

func checkoutVerifiedRepository(ctx context.Context, root *os.Root, repository domain.RunnerRepository, inv *domain.RunnerInvocation) error {
	remote, _, err := gitwork.GitHTTPRepositoryURL(repository.CloneURL)
	origin, valid := gitwork.GitHTTPRemoteEndpoint(remote)
	dir := repository.Dir
	if err != nil || !valid || origin.Scheme != "https" || remote != repository.CloneURL ||
		dir == "" || safeRunnerRepoDir(dir) != dir || strings.ContainsAny(dir, "/\\") || strings.HasPrefix(dir, ".") ||
		repository.GitToken != "" || repository.UseSSH || repository.RequireExistingWorkBranch || repository.CreateNewWorkBranch ||
		repository.PreserveCheckout || repository.SyncWorkBranch || repository.IntegrateBranch != "" || repository.PushIntegrate || repository.SharedPushTarget != "" ||
		!domain.ValidNewWorkBranchName(repository.Ref) || repository.WorkBranch != "" &&
		(!domain.ValidNewWorkBranchName(repository.WorkBranch) || repository.WorkBranch == repository.Ref) {
		return errors.New("invalid frozen HTTPS checkout")
	}
	approved, authorized := inv.GitHTTPSOrigins[origin.Authority]
	credential := inv.GitHTTPCredentials[origin.Scope()]
	if !authorized || credential.Token != "" && (credential.Host != origin.Scope() || credential.Managed) {
		return errors.New("missing exact HTTPS origin authorization or mismatched credential")
	}
	if _, err := root.Lstat(dir); err == nil {
		return verifyExistingCheckout(ctx, root, repository)
	} else if !os.IsNotExist(err) {
		return err
	}
	// Prepare and validate a fresh checkout before making the directory visible
	// to another node. A killed clone cannot leave a usable-looking checkout.
	staged, err := os.MkdirTemp(root.Name(), ".mantis-verified-checkout-")
	if err != nil {
		return err
	}
	defer root.RemoveAll(filepath.Base(staged))
	var auth gitwork.HTTPCredential
	if credential.Token != "" {
		auth = gitwork.HTTPCredential{Username: credential.GitUsername(), Token: credential.Token}
	}
	if err := gitwork.CloneVerifiedHTTPS(ctx, staged, remote, repository.Ref, approved, auth, runnerCloneWatch(&repository)); err != nil {
		return err
	}
	base, found := gitwork.RevParse(ctx, staged, "refs/remotes/origin/"+repository.Ref)
	if !found {
		return errors.New("remote default branch did not resolve to a commit")
	}
	args := []string{"-c", "core.hooksPath=/dev/null", "checkout", "--quiet"}
	if repository.WorkBranch == "" {
		args = append(args, "--detach", base)
	} else {
		args = append(args, "--no-track", "-b", repository.WorkBranch, base)
	}
	if _, err := gitwork.C(ctx, staged, args...); err != nil {
		return err
	}
	if err := configureRepositoryGitIdentity(ctx, staged, inv.GitUserName, inv.GitUserEmail); err != nil {
		return err
	}
	if err := gitwork.RecordBaselineContext(ctx, staged, repository.Ref); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Rename(filepath.Base(staged), dir); err != nil {
		if _, inspect := root.Lstat(dir); inspect != nil {
			return err
		}
		// A parallel node may have completed the same checkout first.
		return verifyExistingCheckout(ctx, root, repository)
	}
	return nil
}

func verifyExistingCheckout(ctx context.Context, root *os.Root, repository domain.RunnerRepository) error {
	if info, err := root.Lstat(repository.Dir); err != nil || !info.IsDir() {
		return errors.New("repository workspace is not a directory")
	}
	if info, err := root.Lstat(filepath.Join(repository.Dir, ".git")); err != nil || !info.IsDir() {
		return errors.New("repository workspace does not contain a complete checkout")
	}
	workspace := filepath.Join(root.Name(), repository.Dir)
	origin, err := gitwork.C(ctx, workspace, "config", "--local", "--get-all", "remote.origin.url")
	if err != nil || origin != repository.CloneURL {
		return errors.New("repository workspace does not match its frozen HTTPS origin")
	}
	branch, err := gitwork.C(ctx, workspace, "branch", "--show-current")
	if err != nil || branch != repository.WorkBranch {
		return errors.New("repository workspace is on a different branch")
	}
	if repository.WorkBranch == "" {
		head, found := gitwork.RevParse(ctx, workspace, "HEAD")
		base, exists := gitwork.RevParse(ctx, workspace, "refs/remotes/origin/"+repository.Ref)
		if !found || !exists || head != base {
			return errors.New("read-only workspace is not at the frozen base checkout")
		}
	}
	return nil
}
