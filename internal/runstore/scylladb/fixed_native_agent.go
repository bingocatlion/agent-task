// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"
)

// FreezeNativeAgentRoles binds the native workflow to the same visible role
// revisions that were authorized at dispatch. Subsequent Workers only read
// the frozen definitions from the persisted run graph.
func FreezeNativeAgentRoles(run *domain.Run, lookup func(string) (domain.AgentDefinition, bool)) error {
	var frozen map[string]domain.AgentDefinition
	var byRole map[string]domain.AgentDefinition
	for _, node := range run.WorkflowSnapshot.Nodes {
		if node.Type != "agent" {
			continue
		}
		if lookup == nil || run.ExecutionContext.ExecutionPool != "" {
			return ErrFixedNativeScriptUnsupported
		}
		role, ok := byRole[node.AgentID]
		if !ok {
			role, ok = lookup(node.AgentID)
		}
		if !ok || !nativeAgentRoleVisible(*run, node, role) {
			return ErrFixedNativeScriptUnsupported
		}
		if _, valid := domain.NativeCodexRoleExecutor(role); !valid {
			return ErrFixedNativeScriptUnsupported
		}
		if frozen == nil {
			frozen = map[string]domain.AgentDefinition{}
			byRole = map[string]domain.AgentDefinition{}
		}
		byRole[role.ID] = role
		frozen[node.ID] = role
	}
	run.NativeAgentRoles = frozen
	return nil
}

func nativeAgentRoleVisible(run domain.Run, node domain.WorkflowNode, role domain.AgentDefinition) bool {
	return role.ID != "" && role.ID == node.AgentID && role.Version > 0 && run.ExecutionContext.ProjectID != "" &&
		domain.CatalogVisible(role.ProjectID, role.Shared, run.ExecutionContext.ProjectID) && (!run.WorkflowSnapshot.Shared || role.Shared)
}

func validNativeAgentNode(run domain.Run, node domain.WorkflowNode) bool {
	role, found := run.NativeAgentRoles[node.ID]
	return found && nativeAgentRoleVisible(run, node, role) && run.ExecutionContext.ResponsibleUserID > 0 &&
		(node.ExecutorID == "" || node.ExecutorID == "codex") && node.Command == "" && node.ScriptLanguage == "" &&
		node.Script == "" && node.SOPWorkflowID == "" && node.RejectTo == "" && node.MaxReworks == 0 &&
		node.RetryStrategy == "" && len(node.CarryOver) == 0 && len(node.ArtifactOutputs) <= 64
}

func buildNativeAgentTask(run domain.Run, node domain.WorkflowNode, index int, identity string) (domain.RunnerTask, error) {
	if index <= 0 || !validNativeAgentNode(run, node) {
		return domain.RunnerTask{}, ErrFixedNativeScriptUnsupported
	}
	role := run.NativeAgentRoles[node.ID]
	executor, valid := domain.NativeCodexRoleExecutor(role)
	if !valid {
		return domain.RunnerTask{}, ErrFixedNativeScriptUnsupported
	}
	id, err := nativeChainID(run.ID, node.ID, index)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	paths, err := fixedNativeOutputPaths(node)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	sandbox, err := normalizeNativeTaskSandbox(run.WorkflowSnapshot.SandboxSnapshot)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	var prompt strings.Builder
	prompt.WriteString("Continue in the workspace prepared by the preceding workflow nodes.\n\nRole instructions:\n")
	prompt.WriteString(strings.ReplaceAll(role.Prompt, "{{input}}", run.Input))
	if strings.TrimSpace(run.Input) != "" && !strings.Contains(role.Prompt, "{{input}}") {
		prompt.WriteString("\n\nWorkflow input:\n" + run.Input)
	}
	if len(node.ArtifactOutputs) > 0 {
		prompt.WriteString("\n\nWrite the following outputs relative to the workspace root:\n")
		for _, artifact := range node.ArtifactOutputs {
			if artifact.Required {
				fmt.Fprintf(&prompt, "- %s at %q (required)\n", artifact.Name, artifact.Path)
			} else {
				fmt.Fprintf(&prompt, "- %s at %q (optional)\n", artifact.Name, artifact.Path)
			}
		}
	}
	task := domain.RunnerTask{ID: id, RunID: run.ID, NodeID: node.ID, RunnerID: run.ExecutionContext.ExecutionRunnerID,
		Provider: executor.Kind, Status: domain.RunnerTaskQueued, MaxAttempts: fixedNativeScriptAttempt, Prompt: prompt.String(),
		Workspace: "runs/" + run.ID + "/workspace", Sandbox: sandbox,
		Action: domain.RunnerTaskActionContinueAgent, ExpectedWorkspaceIdentity: identity,
		Invocation: &domain.RunnerInvocation{RunID: run.ID, NodeID: node.ID, InvocationID: id, Executor: executor, Agent: role,
			DisableBrowser: true, CredentialSource: domain.RuntimeAuthLocal, ReportOutputs: true, ArtifactTransfer: true,
			OutputFiles: paths, RequireWorkspaceIdentity: true}}
	if !domain.ValidRunnerAgentContinuation(task) {
		return domain.RunnerTask{}, ErrFixedNativeScriptUnsupported
	}
	return task, nil
}

// AuthorizeNativeAgentRunner uses the current native Runner and account rows
// for both the admission check and the Runner task ownership fences.
func (r *RunnerTasksRepo) AuthorizeNativeAgentRunner(ctx context.Context, run domain.Run) error {
	if len(run.NativeAgentRoles) == 0 {
		return nil
	}
	execution, sandbox := run.ExecutionContext, run.WorkflowSnapshot.SandboxSnapshot
	if sandbox == nil || execution.ResponsibleUserID <= 0 {
		return errNativeTaskNotEligible
	}
	registration, err := r.registry.readRunner(ctx, execution.ExecutionRunnerID, true)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return errNativeTaskNotEligible
	}
	if err != nil {
		return err
	}
	if !registration.authorizedSession(registration.hash) || !eligibleNativeAgentRunner(registration.runner(), execution, sandbox.Profile.Driver) {
		return errNativeTaskNotEligible
	}
	active, err := r.registry.runnerOwnerActive(ctx, registration.ownerID)
	if err == nil && !active {
		return errNativeTaskNotEligible
	}
	return err
}

func eligibleNativeAgentRunner(runner domain.Runner, execution domain.TelemetryContext, driver string) bool {
	if runner.ID != execution.ExecutionRunnerID || execution.ResponsibleUserID <= 0 || runner.OwnerUserID != execution.ResponsibleUserID ||
		runner.Status != domain.RunnerStatusOnline || !runner.SupportsBoundAgentContinuation() || !runner.SupportsNativeSandbox(driver) ||
		runner.RuntimeAuthModeForUser("codex", execution.ResponsibleUserID) != domain.RuntimeAuthLocal {
		return false
	}
	for _, runtime := range runner.Runtimes {
		if runtime.Provider == "codex" && runtime.Status == domain.RuntimeStatusOnline {
			return true
		}
	}
	return false
}

// AuthorizeNativeAgentOutput grants a file upload only to the original
// authenticated, started Runner attempt and the current Worker intent.
func (r *RunnerTasksRepo) AuthorizeNativeAgentOutput(ctx context.Context, id, runnerID string, attempt int) error {
	row, err := r.readTask(ctx, id, true)
	if err != nil {
		return err
	}
	if r.nativeRuns == nil || row.provider != "codex" || !row.hasLease(runnerID, attempt) ||
		row.status != domain.RunnerTaskRunning || row.started <= 0 {
		return runnertaskstore.ErrLeaseLost
	}
	return r.authorizeStartedNativeContinuation(ctx, row, false)
}

func (r *RunnerTasksRepo) authorizeStartedNativeContinuation(ctx context.Context, row scyllaTaskRow, allowCancellation bool) error {
	command, managed, err := r.nativeRuns.checkedNativeTaskCommand(ctx, row.run, row.id)
	if errors.Is(err, errNativeTaskNotEligible) {
		return runnertaskstore.ErrLeaseLost
	}
	if err != nil {
		return err
	}
	if !managed || !matchesNativeDispatch(command, row.id, row.runner, row.node, row.maxAttempts, row.input) ||
		command.nativeScript.StartedAttempt != row.attempt || !allowCancellation && (row.desired != "" || command.run.CancelRequested) {
		return runnertaskstore.ErrLeaseLost
	}
	err = r.AuthorizeNativeAgentRunner(ctx, command.run)
	if errors.Is(err, errNativeTaskNotEligible) {
		return runnertaskstore.ErrLeaseLost
	}
	return err
}
