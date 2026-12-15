// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/gitwork"
	"agentflow/internal/runstore"
)

type fixedRunHeaderReader interface {
	RunHeader(string) (domain.Run, error)
}

// fixedRepositorySnapshots reconstructs checkout metadata from the active
// project's catalog. Only IDs and a read-only selection come from the caller.
func (e *Engine) fixedRepositorySnapshots(ec domain.TelemetryContext, selected []domain.RepositoryContext, dispatch *runstore.Dispatch) ([]domain.RepositoryContext, error) {
	if len(selected) == 0 {
		return nil, nil
	}
	if missingExecutionDependency(e.executionConfiguration.Repositories) || dispatch == nil {
		return nil, fmt.Errorf("%w: project repository catalog", ErrFixedRunnerFeatureUnavailable)
	}
	project, found := e.executionProject(ec.ProjectID)
	if !found || project.ArchivedAt != nil {
		return nil, apperr.New(apperr.NotFound, "当前项目不存在或已归档")
	}
	snapshots, err := gitcredentialstore.FreezeFixedRepositories(ec.ProjectID, dispatch.DispatchKey, selected,
		e.executionConfiguration.Repositories.Repository)
	if errors.Is(err, gitcredentialstore.ErrFixedCheckout) {
		return nil, fmt.Errorf("%w: %w", ErrFixedRunnerFeatureUnavailable, err)
	}
	return snapshots, err
}

func (e *Engine) validateFixedRepositorySnapshots(ec domain.TelemetryContext, repositories []domain.RepositoryContext) error {
	if len(repositories) == 0 {
		return nil
	}
	runner, found := e.executionRunnerDirectory().Runner(ec.ExecutionRunnerID)
	if !found || !fixedRunnerGitCapable(runner) {
		return fmt.Errorf("%w: HTTPS checkout requires Runner %s or newer", ErrFixedRunnerFeatureUnavailable, domain.RunnerVersionVerifiedGitCheckout)
	}
	return validateFixedRepositoryDefinitions(repositories)
}

func fixedRunnerGitCapable(runner domain.Runner) bool {
	return runner.ID != "" && runner.SupportsVerifiedGitCheckout() && runner.SupportsReportedOutputs()
}

func validateFixedRepositoryDefinitions(repositories []domain.RepositoryContext) error {
	if err := gitcredentialstore.ValidateFixedRepositories(repositories); err != nil {
		return fmt.Errorf("%w: %w", ErrFixedRunnerFeatureUnavailable, err)
	}
	return nil
}

// FixedGitCheckoutAuthorities gates claim-time credential and egress settings
// on the scoped run snapshot, rather than on authority names in a task payload.
func (e *Engine) FixedGitCheckoutAuthorities(task domain.RunnerTask) ([]string, error) {
	invocation := task.Invocation
	if !e.fixedRunnerRuntime || invocation == nil || !invocation.VerifiedGitHTTPS && invocation.Repository == nil && len(invocation.Repositories) == 0 {
		return nil, nil
	}
	if !invocation.VerifiedGitHTTPS {
		return nil, fmt.Errorf("fixed Runner repository task lacks a verified HTTPS checkout")
	}
	headers, ok := e.runLifecycle.(fixedRunHeaderReader)
	if !ok {
		return nil, fmt.Errorf("%w: checked run header read for HTTPS checkout", ErrFixedRunnerFeatureUnavailable)
	}
	run, err := headers.RunHeader(task.RunID)
	if err != nil {
		return nil, err
	}
	if run.ID == "" || strings.TrimSpace(run.ExecutionContext.ProjectID) == "" || !run.ExecutionContext.ExecutionPinned ||
		run.ExecutionContext.ExecutionRunnerID != task.RunnerID || run.ExecutionContext.ResponsibleUserID <= 0 || invocation.RunID != run.ID ||
		invocation.GitHTTPUserID != run.ExecutionContext.ResponsibleUserID || invocation.GitSSHUserID != 0 || invocation.Repository != nil ||
		invocation.NodeID != task.NodeID || task.Action != "" ||
		!slices.ContainsFunc(run.WorkflowSnapshot.Nodes, func(node domain.WorkflowNode) bool { return node.ID == task.NodeID }) {
		return nil, fmt.Errorf("HTTPS checkout task does not match its execution scope")
	}
	if err := e.validateFixedRepositorySnapshots(run.ExecutionContext, run.RepositoryContexts()); err != nil {
		return nil, err
	}
	expected := &domain.RunnerInvocation{}
	bindRunnerRepositories(expected, run, "", "")
	if len(expected.Repositories) == 0 || !slices.Equal(expected.Repositories, invocation.Repositories) {
		return nil, fmt.Errorf("HTTPS checkout task does not match its frozen repositories")
	}
	origins := make([]string, 0, len(expected.Repositories))
	for _, repository := range expected.Repositories {
		endpoint, _ := gitwork.GitHTTPRemoteEndpoint(repository.CloneURL)
		if !slices.Contains(origins, endpoint.Authority) {
			origins = append(origins, endpoint.Authority)
		}
	}
	return origins, nil
}
