// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"reflect"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/gitwork"
)

func fixedNativeGitRepositories(run domain.Run) ([]domain.RunnerRepository, error) {
	repositories := run.RepositoryContexts()
	if len(repositories) == 0 {
		return nil, nil
	}
	if len(run.Repositories) == 0 || run.Repository != run.Repositories[0] || len(repositories) > 64 ||
		run.ExecutionContext.ResponsibleUserID <= 0 || run.WorkflowSnapshot.Status != "published" ||
		gitcredentialstore.ValidateFixedRepositories(repositories) != nil {
		return nil, ErrFixedNativeScriptUnsupported
	}
	out := make([]domain.RunnerRepository, 0, len(repositories))
	for _, repository := range repositories {
		out = append(out, domain.RunnerRepository{RepositoryID: repository.RepositoryID, Name: repository.Name,
			CloneURL: repository.CloneURL, Ref: repository.BaseBranch, WorkBranch: repository.WorkBranch, Dir: repository.WorkspaceDir})
	}
	if !validFixedNativeGitRepositories(out) {
		return nil, ErrFixedNativeScriptUnsupported
	}
	return out, nil
}

func validFixedNativeGitRepositories(repositories []domain.RunnerRepository) bool {
	if len(repositories) == 0 || len(repositories) > 64 {
		return false
	}
	ids, dirs := make(map[string]bool, len(repositories)), make(map[string]bool, len(repositories))
	for _, repo := range repositories {
		remote, _, err := gitwork.GitHTTPRepositoryURL(repo.CloneURL)
		endpoint, valid := gitwork.GitHTTPRemoteEndpoint(remote)
		dir := strings.ToLower(repo.Dir)
		allowed := domain.RunnerRepository{RepositoryID: repo.RepositoryID, Name: repo.Name, CloneURL: remote, Ref: repo.Ref,
			WorkBranch: repo.WorkBranch, Dir: repo.Dir}
		if err != nil || !valid || endpoint.Scheme != "https" || repo != allowed || !validProjectID(repo.RepositoryID) ||
			!domain.SafeWorkspaceRelPath(repo.Dir) || strings.ContainsAny(repo.Dir, "/\\") || strings.HasPrefix(repo.Dir, ".") ||
			!domain.ValidNewWorkBranchName(repo.Ref) || repo.WorkBranch != "" &&
			(!domain.ValidNewWorkBranchName(repo.WorkBranch) || domain.SameGitBranch(repo.WorkBranch, repo.Ref)) ||
			ids[repo.RepositoryID] || dirs[dir] {
			return false
		}
		ids[repo.RepositoryID], dirs[dir] = true, true
	}
	return true
}

// NativeGitCheckoutAuthorities binds claim-time egress to the exact native
// run, project, Runner and immutable script intent. It carries no credentials.
func (r *RunsRepo) NativeGitCheckoutAuthorities(ctx context.Context, task domain.RunnerTask) (string, []string, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, _, err := r.checkedNativeTaskCommand(ctx, task.RunID, task.ID)
	if err != nil {
		return "", nil, err
	}
	intent, invocation := command.nativeScript, task.Invocation
	if invocation == nil || !invocation.VerifiedGitHTTPS || intent == nil || task.LeaseOwner != task.RunnerID ||
		task.Attempt != fixedNativeScriptAttempt || task.Action != "" ||
		!matchesFixedNativeTaskInput(command, task.ID, task.RunnerID, task.NodeID, task.MaxAttempts, intent.Input) {
		return "", nil, ErrFixedNativeScriptConflict
	}
	expected, err := intent.task(command.run.ID)
	frozen, shapeErr := fixedNativeGitRepositories(command.run)
	target := command.run.ExecutionContext
	if err != nil || shapeErr != nil || expected.Invocation == nil || !expected.Invocation.VerifiedGitHTTPS ||
		target.ProjectID != command.projectID || !target.ExecutionPinned || target.ExecutionRunnerID != task.RunnerID ||
		invocation.RunID != command.run.ID || invocation.NodeID != task.NodeID || invocation.InvocationID != task.ID ||
		invocation.GitHTTPUserID != target.ResponsibleUserID || !slices.Equal(frozen, expected.Invocation.Repositories) ||
		!reflect.DeepEqual(expected.Invocation, invocation) {
		return "", nil, ErrFixedNativeScriptConflict
	}
	origins := make([]string, 0, len(frozen))
	for _, repository := range frozen {
		endpoint, _ := gitwork.GitHTTPRemoteEndpoint(repository.CloneURL)
		if !slices.Contains(origins, endpoint.Authority) {
			origins = append(origins, endpoint.Authority)
		}
	}
	return command.projectID, origins, nil
}
