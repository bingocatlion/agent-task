// SPDX-License-Identifier: GPL-3.0-only

package domain

import (
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"
)

// BuiltInCodexExecutor is the canonical command used by local and remote Codex invocations.
func BuiltInCodexExecutor() ExecutorDefinition {
	return ExecutorDefinition{
		ID: "codex", Name: "Codex", Kind: "codex", Binary: "codex",
		Args: []string{"exec", "--json", "--sandbox", "workspace-write", "--skip-git-repo-check"}, Protocol: "jsonl",
	}
}

// NativeCodexRoleExecutor resolves the bounded Codex contract for a role without
// consulting machine defaults or carrying additional executable assets.
func NativeCodexRoleExecutor(role AgentDefinition) (ExecutorDefinition, bool) {
	executor := BuiltInCodexExecutor()
	executor.Model, executor.Effort = role.Model, role.Effort
	if role.ID == "" || strings.TrimSpace(role.Prompt) == "" || len(role.Prompt) > 32<<10 ||
		!utf8.ValidString(role.Prompt) || strings.ContainsRune(role.Prompt, 0) || role.ExecutorID != executor.ID ||
		role.Loop.Enabled || len(role.Rules)+len(role.Skills)+len(role.MCPServers)+len(role.Verification) != 0 ||
		executor.Model != "" && (ValidateCLIModelID(executor.Model) != nil || strings.HasPrefix(executor.Model, "-")) ||
		executor.Effort != "" && !slices.Contains(ExecutorEffortLevels[executor.Kind], executor.Effort) {
		return ExecutorDefinition{}, false
	}
	frozen := AgentDefinition{ID: role.ID, Name: role.Name, Version: role.Version, ProjectID: role.ProjectID,
		Shared: role.Shared, Description: role.Description, Prompt: role.Prompt, UpdatedAt: role.UpdatedAt,
		ExecutorID: role.ExecutorID, Model: role.Model, Effort: role.Effort, Loop: role.Loop,
		Rules: role.Rules, Skills: role.Skills, MCPServers: role.MCPServers, Verification: role.Verification}
	return executor, reflect.DeepEqual(frozen, role)
}

// ValidRunnerAgentContinuation checks the bounded wire contract for running a
// frozen Codex role inside an existing native workspace. The control plane
// separately authorizes the Runner's account, provider, and task attempt.
func ValidRunnerAgentContinuation(task RunnerTask) bool {
	inv := task.Invocation
	if task.Action != RunnerTaskActionContinueAgent || task.Provider != "codex" ||
		!SafeWorkspaceRelPath(task.RunID) || strings.ContainsAny(task.RunID, "/\x00") || strings.TrimSpace(task.RunID) != task.RunID ||
		task.ID == "" || task.NodeID == "" || task.Workspace != "runs/"+task.RunID+"/workspace" ||
		!ValidRunnerWorkspaceIdentity(task.ExpectedWorkspaceIdentity) || task.WorkspaceCleanupGeneration != 0 ||
		task.Command != "" || len(task.Args)+len(task.ProjectCredentialIDs)+len(task.ProjectCredentialEnv) != 0 ||
		task.GitSSHKnownHosts != nil || strings.TrimSpace(task.Prompt) == "" ||
		strings.HasPrefix(strings.TrimSpace(task.Prompt), "-") || len(task.Prompt) > 32<<10 ||
		!utf8.ValidString(task.Prompt) || strings.ContainsRune(task.Prompt, 0) ||
		task.Sandbox == nil || task.Sandbox.Requirements != nil || inv == nil {
		return false
	}
	profile := task.Sandbox.Profile
	switch profile.Driver {
	case SandboxDriverNative, SandboxDriverSeatbelt, SandboxDriverBwrap:
	default:
		return false
	}
	if ValidateFrozenSandbox(profile) != nil || profile.Privileged || profile.Dockerfile != nil ||
		profile.DockerfileID != "" || task.Sandbox.Dockerfile != nil || len(profile.Environment) != 0 {
		return false
	}
	executor, valid := NativeCodexRoleExecutor(inv.Agent)
	if !valid || !reflect.DeepEqual(executor, inv.Executor) {
		return false
	}
	if len(inv.OutputFiles) > 64 {
		return false
	}
	for _, output := range inv.OutputFiles {
		if !SafeWorkspaceRelPath(output) || strings.ContainsRune(output, 0) || output == ".agentflow" || strings.HasPrefix(output, ".agentflow/") {
			return false
		}
	}
	allowed := RunnerInvocation{RunID: task.RunID, NodeID: task.NodeID, InvocationID: task.ID,
		Executor: executor, Agent: inv.Agent, CredentialSource: RuntimeAuthLocal, DisableBrowser: true,
		ReportOutputs: true, ArtifactTransfer: true, RequireWorkspaceIdentity: true, OutputFiles: inv.OutputFiles}
	return reflect.DeepEqual(allowed, *inv)
}
