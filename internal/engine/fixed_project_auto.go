// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"cmp"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

// planProjectAutoRunner evaluates the snapshot provided by admission for an
// unbound dispatch. The datastore rechecks the current project grant, runner
// capabilities, ready state and quota before committing this selection.
func (e *Engine) planProjectAutoRunner(run domain.Run, runner domain.Runner) (runstore.AutoAssignPlan, bool) {
	var zero runstore.AutoAssignPlan
	if !unboundProjectAuto(run.ExecutionContext) || run.Status != "queued" || run.WorkflowSnapshot.SandboxSnapshot == nil ||
		runner.ID == "" || runner.OwnerUserID <= 0 || runner.DefaultSelectionBlocker() != "" || !runner.SupportsReportedOutputs() {
		return zero, false
	}
	profile := run.WorkflowSnapshot.SandboxSnapshot.Profile
	candidate := autoAssignCandidate{runner: runner, shared: true}
	if profile.ID == "" || profile.ID != run.WorkflowSnapshot.SandboxProfileID || profile.Privileged ||
		profile.HasCPUMemoryLimits() && !runner.SupportsDockerSandboxLimits() || !e.candidateSupportsSandbox(candidate, profile.Driver) {
		return zero, false
	}
	wf := run.WorkflowSnapshot
	if slices.ContainsFunc(wf.Nodes, func(node domain.WorkflowNode) bool { return node.Type == "script" || node.Type == "command" }) &&
		!runner.SupportsProvider("terminal") {
		return zero, false
	}
	bound := candidate.bind(run.ExecutionContext)
	bound.ExecutionPinned = true
	if err := autoAssignRunnerCapabilities(runner, wf, bound, run.RepositoryContexts()); err != nil {
		return zero, false
	}
	access := sopExecutorAccess{runner: runner, usesRunner: true, execution: bound}
	defaults, required, err := e.planSOPExecutorsWithAccess(wf, bound, access, true)
	if err != nil || slices.ContainsFunc(required, func(req SOPExecutorRequirement) bool { return !req.Configured }) {
		return zero, false
	}
	wf.ExecutorDefaults = defaults
	if err := e.checkFixedRunnerWorkflow(wf, run.RepositoryContexts(), bound, runner, false, false); err != nil ||
		e.checkFixedSOPChildren(wf, run.RepositoryContexts(), bound, runner, false) != nil {
		return zero, false
	}
	return runstore.AutoAssignPlan{ExecutionContext: bound, ExecutorDefaults: defaults,
		EventMessage: "已自动分配至执行机器 " + cmp.Or(runner.Name, runner.ID)}, true
}
