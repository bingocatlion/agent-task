// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

type fixedChildStart struct {
	lifecycle  runstore.ChildLifecycle
	parent     domain.Run
	generation int
	attempt    int
}

type fixedChildTaskFenceKey struct{}

type fixedChildTaskFence struct {
	owner, runID, nodeID string
	generation, attempt  int
}

func fenceFixedChildTask(ctx context.Context, task *domain.RunnerTask) {
	fence, ok := ctx.Value(fixedChildTaskFenceKey{}).(fixedChildTaskFence)
	if ok && fence.runID == task.RunID && fence.nodeID == task.NodeID {
		task.ExecutionLeaseOwner, task.ExecutionLeaseGeneration, task.ExecutionNodeAttempt = fence.owner, fence.generation, fence.attempt
	}
}

func (e *Engine) fixedSOPDefinition(id, projectID, sandboxID string) (domain.WorkflowDefinition, error) {
	wf, found := e.workflowDefinition(id)
	if !found || wf.Status == "archived" || !wf.Generic && !domain.CatalogVisible(wf.ProjectID, wf.Shared, projectID) {
		return domain.WorkflowDefinition{}, apperr.New(apperr.NotFound, "当前项目可用的子 LOOP 不存在")
	}
	// A child is a call into the existing checkout. Its catalog setting
	// cannot replace an in-use sandbox or start a separate environment.
	wf.SandboxProfileID = sandboxID
	wf.AutoSelectSandbox = false
	return wf, nil
}

func (e *Engine) startFixedChild(ctx context.Context, parent domain.Run, node domain.WorkflowNode,
	execution domain.TelemetryContext, generation, attempt int,
) (domain.Run, error) {
	lifecycle, ok := e.runLifecycle.(runstore.ChildLifecycle)
	sandbox := parent.WorkflowSnapshot.SandboxSnapshot
	if !ok || !e.ownsRun(parent) || parent.Generation != generation || sandbox == nil || sandbox.Profile.ID == "" ||
		parent.WorkflowSnapshot.SandboxProfileID != sandbox.Profile.ID || sandbox.Profile.Privileged {
		return domain.Run{}, fmt.Errorf("%w: child LOOP requires the active parent lease and frozen sandbox", ErrFixedRunnerFeatureUnavailable)
	}
	wf, err := e.fixedSOPDefinition(strings.TrimSpace(node.SOPWorkflowID), execution.ProjectID, sandbox.Profile.ID)
	if err != nil {
		return domain.Run{}, err
	}
	runner, _ := e.executionRunnerDirectory().Runner(execution.ExecutionRunnerID)
	if err := fixedSOPRunnerRequirements(wf, parent.RepositoryContexts(), execution, runner); err != nil {
		return domain.Run{}, err
	}
	start := &fixedChildStart{lifecycle: lifecycle, parent: parent, generation: generation, attempt: attempt}
	return e.startWorkflowDefinitionSeeded(ctx, wf, sopChildInput(parent, node), nil, execution, false, nil, nil, start)
}

func fixedChildMatches(parent, child domain.Run, nodeID string) bool {
	a, b := parent.ExecutionContext, child.ExecutionContext
	return b.ParentRunID == parent.ID && b.ParentNodeID == nodeID && b.WorkspaceRunID == workspaceRunID(parent) &&
		b.ProjectID == a.ProjectID && b.ResponsibleUserID == a.ResponsibleUserID && b.ExecutionRunnerID == a.ExecutionRunnerID &&
		b.ExecutionMode == a.ExecutionMode && b.ExecutionPool == a.ExecutionPool && b.ExecutionPinned == a.ExecutionPinned &&
		b.RunnerWorkspaceLayout == a.RunnerWorkspaceLayout && b.IssueID == a.IssueID && b.TaskID == a.TaskID &&
		child.ConcurrencyExempt == parent.ConcurrencyExempt && slices.Equal(child.RepositoryContexts(), parent.RepositoryContexts()) &&
		reflect.DeepEqual(child.WorkflowSnapshot.SandboxSnapshot, parent.WorkflowSnapshot.SandboxSnapshot)
}

func (e *Engine) preflightFixedSOPChildren(wf domain.WorkflowDefinition, repositories []domain.RepositoryContext,
	ec domain.TelemetryContext, awaitingTarget bool,
) error {
	if !e.NestedRunnerWorkflowsAvailable() || !slices.ContainsFunc(wf.Nodes, func(node domain.WorkflowNode) bool { return node.Type == "sop" }) {
		return nil
	}
	var runner domain.Runner
	if !awaitingTarget {
		runner, _ = e.executionRunnerDirectory().Runner(ec.ExecutionRunnerID)
	}
	return e.checkFixedSOPChildren(wf, repositories, ec, runner, awaitingTarget)
}

// checkFixedSOPChildren checks descendants during submission and auto
// placement. Existing runs use their saved children instead of requiring a
// re-read of their descendants' current catalog entries on restart.
func (e *Engine) checkFixedSOPChildren(root domain.WorkflowDefinition, repositories []domain.RepositoryContext,
	ec domain.TelemetryContext, runner domain.Runner, awaitingTarget bool,
) error {
	active := map[string]bool{root.ID: true}
	checked := map[string]int{}
	var visit func(domain.WorkflowDefinition, int) error
	visit = func(wf domain.WorkflowDefinition, depth int) error {
		for _, node := range wf.Nodes {
			if node.Type != "sop" {
				continue
			}
			childID := strings.TrimSpace(node.SOPWorkflowID)
			if active[childID] || depth >= maxSOPNesting {
				return fmt.Errorf("子 LOOP %q 出现循环或超过 %d 层", childID, maxSOPNesting)
			}
			if priorDepth, ok := checked[childID]; ok && priorDepth >= depth {
				continue
			}
			child, err := e.fixedSOPDefinition(childID, ec.ProjectID, root.SandboxProfileID)
			if err != nil {
				return err
			}
			if !awaitingTarget {
				child.ExecutorDefaults, err = e.fixedSOPExecutorDefaults(child, ec, runner)
				if err != nil {
					return err
				}
				if err := fixedSOPRunnerRequirements(child, repositories, ec, runner); err != nil {
					return err
				}
			}
			if err := e.checkFixedRunnerWorkflow(child, repositories, ec, runner, awaitingTarget, true); err != nil {
				return err
			}
			active[childID] = true
			if err := visit(child, depth+1); err != nil {
				return err
			}
			checked[childID] = depth
			delete(active, childID)
		}
		return nil
	}
	return visit(root, 1)
}

func fixedSOPRunnerRequirements(wf domain.WorkflowDefinition, repositories []domain.RepositoryContext,
	ec domain.TelemetryContext, runner domain.Runner,
) error {
	if slices.ContainsFunc(wf.Nodes, isScriptNode) && !runner.SupportsProvider("terminal") {
		return fmt.Errorf("子 LOOP %q 需要执行机器支持终端任务", wf.ID)
	}
	return autoAssignRunnerCapabilities(runner, wf, ec, repositories)
}

func (e *Engine) fixedSOPExecutorDefaults(wf domain.WorkflowDefinition, ec domain.TelemetryContext, runner domain.Runner) (map[string]domain.AssistantDefaults, error) {
	access := sopExecutorAccess{runner: runner, usesRunner: true, execution: ec}
	defaults, _, err := e.planSOPExecutorsWithAccess(wf, ec, access, false)
	return defaults, err
}

func (e *Engine) copyFixedChildArtifact(ctx context.Context, source domain.Artifact, target *domain.Artifact) error {
	meta, body, err := e.artifacts().OpenArtifactContent(ctx, source.RunID, source.ID)
	if err != nil {
		return err
	}
	defer body.Close()
	blob, err := e.artifacts().SaveArtifactBlob(ctx, target.RunID, target.ID, body)
	if err != nil {
		return err
	}
	if blob.Size != meta.Size || blob.SHA256 != meta.SHA256 {
		return fmt.Errorf("子 LOOP 产物校验失败")
	}
	target.Content, target.BlobID, target.Size, target.SHA256 = "", blob.ID, blob.Size, blob.SHA256
	return nil
}
