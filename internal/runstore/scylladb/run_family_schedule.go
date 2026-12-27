// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const maxFamilyWorkflowNodes = 256

func hasFamilySOP(run domain.Run) bool {
	return slices.ContainsFunc(run.WorkflowSnapshot.Nodes, func(node domain.WorkflowNode) bool { return node.Type == "sop" })
}

// UsesRunFamily validates a new fixed Run before the Worker commits its
// irreversible handoff. Older execution catalogs have no family scheduler.
func (r *RunsRepo) UsesRunFamily(ctx context.Context, run domain.Run) (bool, error) {
	if !r.familyHandoff || !hasFamilySOP(run) {
		return false, nil
	}
	if !validFamilyRoot(run) {
		return false, ErrFixedNativeScriptUnsupported
	}
	if err := r.validateRunFamily(ctx, run); err != nil {
		return false, err
	}
	return true, nil
}

// ValidateNativeSubmission checks the unpersisted graph before allocating its
// queue position. Its database revision is assigned by the command store.
func (r *RunsRepo) ValidateNativeSubmission(ctx context.Context, run domain.Run) error {
	if !hasFamilySOP(run) {
		return ValidateFixedNativeWorkflow(run)
	}
	// An automatic proposal has no machine until placement. Use the same
	// nonpersisted scope as native script validation to check the graph.
	if unplacedProjectAutoRun(run) {
		run = withProjectAutoRunner(run, "project-auto-validation")
	}
	if !r.familyHandoff || !validFamilyRunScope(run) || run.WorkflowSnapshot.Status != "published" {
		return ErrFixedNativeScriptUnsupported
	}
	return r.validateRunFamily(ctx, run)
}

func (r *RunsRepo) validateRunFamily(ctx context.Context, run domain.Run) error {
	left := maxFamilyWorkflowNodes
	return r.families.validateFamilyTree(ctx, run, make(map[string]bool), &left)
}

func (s runFamilyAuthority) validateFamilyTree(ctx context.Context, run domain.Run, active map[string]bool, left *int) error {
	if active[run.WorkflowID] || len(active) > runstore.NativeRunnerChildMaxLineage || len(run.Nodes) > *left {
		return ErrFixedNativeScriptUnsupported
	}
	if err := validateFamilyGraph(run); err != nil {
		return err
	}
	*left -= len(run.Nodes)
	active[run.WorkflowID] = true
	defer delete(active, run.WorkflowID)
	for _, node := range run.WorkflowSnapshot.Nodes {
		if node.Type != "sop" {
			continue
		}
		child, err := s.familyChildDraft(ctx, run, "", node)
		if err != nil {
			return err
		}
		if err := s.validateFamilyTree(ctx, child, active, left); err != nil {
			return err
		}
	}
	return nil
}

func validateFamilyGraph(run domain.Run) error {
	wf := run.WorkflowSnapshot
	if !validFixedNativeExecution(run) || len(run.RepositoryContexts()) != 0 || len(run.NativeAgentRoles) != 0 ||
		wf.ID != run.WorkflowID || wf.Status == "archived" || len(wf.Nodes) != len(run.Nodes) ||
		len(wf.Nodes) == 0 || len(wf.Nodes) > maxFamilyWorkflowNodes {
		return ErrFixedNativeScriptUnsupported
	}
	if _, err := normalizeNativeTaskSandbox(wf.SandboxSnapshot); err != nil {
		return err
	}
	counts := make(map[string]int, len(wf.Nodes))
	for _, node := range wf.Nodes {
		if !validFixedNativeNode(run, node) || node.MaxReworks != 0 || node.RejectTo != "" ||
			len(node.CarryOver) != 0 || node.RetryStrategy != "" {
			return ErrFixedNativeScriptUnsupported
		}
		if _, exists := counts[node.ID]; exists {
			return ErrFixedNativeScriptUnsupported
		}
		counts[node.ID] = 0
		switch node.Type {
		case "script":
			if !validFamilyShell(node) {
				return ErrFixedNativeScriptUnsupported
			}
			if _, err := fixedNativeOutputPaths(node); err != nil {
				return err
			}
		case "sop":
			if !validProjectID(node.SOPWorkflowID) || node.AgentID != "" || node.ExecutorID != "" ||
				node.Script != "" || node.ScriptLanguage != "" || node.Command != "" || len(node.ArtifactOutputs) != 0 {
				return ErrFixedNativeScriptUnsupported
			}
		case "approval":
			if !validFixedNativeApprovalDefinition(node) {
				return ErrFixedNativeScriptUnsupported
			}
		default:
			return ErrFixedNativeScriptUnsupported
		}
	}
	return validateFamilyEdges(wf.Edges, counts)
}

func validFamilyShell(node domain.WorkflowNode) bool {
	return node.Type == "script" && node.ScriptLanguage == "shell" && strings.TrimSpace(node.Script) != "" && len(node.Script) <= 128<<10 &&
		node.Command == "" && node.AgentID == "" && node.ExecutorID == "" && node.SOPWorkflowID == ""
}

func validateFamilyEdges(edges []domain.WorkflowEdge, counts map[string]int) error {
	if len(edges) > maxFamilyWorkflowNodes*4 {
		return ErrFixedNativeScriptUnsupported
	}
	outgoing := make(map[string][]string)
	for _, edge := range edges {
		_, from := counts[edge.Source]
		_, to := counts[edge.Target]
		if !from || !to || edge.When != "" && edge.When != "success" {
			return ErrFixedNativeScriptUnsupported
		}
		outgoing[edge.Source] = append(outgoing[edge.Source], edge.Target)
		counts[edge.Target]++
	}
	var ready []string
	for id, count := range counts {
		if count == 0 {
			ready = append(ready, id)
		}
	}
	var seen int
	for len(ready) > 0 {
		id := ready[len(ready)-1]
		ready = ready[:len(ready)-1]
		seen++
		for _, next := range outgoing[id] {
			counts[next]--
			if counts[next] == 0 {
				ready = append(ready, next)
			}
		}
	}
	if seen != len(counts) {
		return ErrFixedNativeScriptUnsupported
	}
	return nil
}

func (s runFamilyAuthority) familyChildDraft(ctx context.Context, parent domain.Run, root string, node domain.WorkflowNode) (domain.Run, error) {
	definition, found, err := s.workflows.WorkflowContext(ctx, node.SOPWorkflowID)
	if err != nil {
		return domain.Run{}, err
	}
	if !found || definition.Status != "published" ||
		!definition.Generic && !domain.CatalogVisible(definition.ProjectID, definition.Shared, parent.ExecutionContext.ProjectID) {
		return domain.Run{}, ErrFixedNativeScriptUnsupported
	}
	execution := parent.ExecutionContext
	execution.RunID, execution.WorkflowID, execution.WorkflowVersion = "", definition.ID, definition.Version
	execution.ParentRunID, execution.ParentNodeID, execution.WorkspaceRunID = parent.ID, node.ID, root
	definition.SandboxProfileID = parent.WorkflowSnapshot.SandboxProfileID
	definition.SandboxSnapshot = parent.WorkflowSnapshot.SandboxSnapshot
	definition.AutoSelectSandbox = false
	nodes := make(map[string]*domain.NodeRun, len(definition.Nodes))
	for _, n := range definition.Nodes {
		nodes[n.ID] = &domain.NodeRun{NodeID: n.ID, Status: "pending"}
	}
	return domain.Run{WorkflowID: definition.ID, WorkflowSnapshot: definition, Status: "running", Nodes: nodes,
		Input: parent.Input, ExecutionContext: execution, ConcurrencyExempt: parent.ConcurrencyExempt}, nil
}

// StartHeldRunFamily transfers one Worker grant from a current Held slot. A
// restart in either partition resumes the same root under the same admission.
func (c *FixedAdmissionCoordinator) StartHeldRunFamily(ctx context.Context, ticket FixedAdmissionTicket,
	lease FixedWorkerLease, ttl time.Duration, artifacts *ArtifactsRepo,
) error {
	if lease.Ticket != ticket || lease.Fence.FirstClaim.RunID != ticket.RunID || !verifyRunTicket(ticket, FixedAdmissionHeld) {
		return ErrRunFamilyHandoffConflict
	}
	op := admissionOperation(ticket.RunID, ticket.Epoch, "run-family-handoff")
	if _, err := c.runs.BeginRunFamilyHandoff(ctx, lease.Fence, op); err != nil {
		return err
	}
	return c.ReconcileHeldRunFamily(ctx, ticket, lease.Fence.WorkerID, ttl, artifacts, nil)
}

func (s runFamilyAuthority) advanceFamilyGraph(ctx context.Context, head runFamilyHead, run domain.Run, depth int) (bool, error) {
	if depth > runstore.NativeRunnerChildMaxLineage {
		return false, runstore.ErrRunChildConflict
	}
	if run.Status != "running" || run.PauseRequested || run.CancelRequested {
		return false, nil
	}
	var active bool
	for _, definition := range run.WorkflowSnapshot.Nodes {
		state := run.Nodes[definition.ID]
		if state == nil {
			return false, runstore.ErrRunChildConflict
		}
		switch state.Status {
		case "waiting_approval":
			return false, nil
		case "running":
			active = true
			changed, err := s.advanceFamilyNode(ctx, head, run, definition, state, depth)
			if changed || err != nil {
				return changed, err
			}
		}
	}
	if active {
		return false, nil
	}
	complete := true
	for _, node := range run.Nodes {
		switch node.Status {
		case "failed", "cancelled":
			run.Status = node.Status
			return true, s.writeGraph(ctx, head.root, run, head.lease.Owner, head.lease.Generation)
		case "succeeded":
		default:
			complete = false
		}
	}
	if complete {
		run.Status = "succeeded"
		return true, s.writeGraph(ctx, head.root, run, head.lease.Owner, head.lease.Generation)
	}
	for _, definition := range run.WorkflowSnapshot.Nodes {
		state := run.Nodes[definition.ID]
		if state.Status != "pending" || slices.ContainsFunc(run.WorkflowSnapshot.Edges, func(edge domain.WorkflowEdge) bool {
			return edge.Target == definition.ID && (run.Nodes[edge.Source] == nil || run.Nodes[edge.Source].Status != "succeeded")
		}) {
			continue
		}
		state.Status, state.Attempt, state.StartedAt = "running", 1, head.now
		if definition.Type == "approval" {
			state.Status, run.Status = "waiting_approval", "waiting"
		}
		return true, s.writeGraph(ctx, head.root, run, head.lease.Owner, head.lease.Generation)
	}
	return false, runstore.ErrRunChildConflict
}

func (s runFamilyAuthority) advanceFamilyNode(ctx context.Context, head runFamilyHead, run domain.Run,
	node domain.WorkflowNode, state *domain.NodeRun, depth int,
) (bool, error) {
	switch node.Type {
	case "sop":
		if state.ChildRunID == "" {
			draft, err := s.familyChildDraft(ctx, run, head.root, node)
			if err != nil {
				return false, err
			}
			remaining := maxFamilyWorkflowNodes
			if err := s.validateFamilyTree(ctx, draft, map[string]bool{run.WorkflowID: true}, &remaining); err != nil {
				return false, err
			}
			_, _, err = s.attach(ctx, head.root, draft, head.lease.Owner, head.lease.Generation, state.Attempt)
			return true, err
		}
		attempt := runFamilyAttempt{Parent: run.ID, Node: node.ID, Number: state.Attempt}
		child, err := s.readFamilyChild(ctx, head, run, attempt, state.ChildRunID, node.SOPWorkflowID)
		if err != nil {
			return false, err
		}
		if !domain.TerminalRunStatus(child.Status) {
			return s.advanceFamilyGraph(ctx, head, child, depth+1)
		}
		state.Status, state.FinishedAt, state.Activity = child.Status, child.UpdatedAt, ""
		if child.Status != "succeeded" {
			state.Error = "子 LOOP 结束于 " + child.Status
		}
		return true, s.writeGraph(ctx, head.root, run, head.lease.Owner, head.lease.Generation)
	case "script":
		return s.advanceFamilyScript(ctx, head, run, state)
	default:
		return false, runstore.ErrRunChildConflict
	}
}

func (s runFamilyAuthority) advanceFamilyScript(ctx context.Context, head runFamilyHead, run domain.Run, state *domain.NodeRun) (bool, error) {
	target := runFamilyTaskNode{RunID: run.ID, NodeID: state.NodeID, Attempt: state.Attempt}
	id, err := familyScriptTaskID(target)
	if err != nil {
		return false, err
	}
	receipt, raw, err := s.readFamilyTask(ctx, runFamilyTaskCandidate{Root: head.root, TaskID: id})
	if err != nil {
		return false, err
	}
	if raw == nil || receipt.Claim == (gocql.UUID{}) && receipt.Generation < head.lease.Generation {
		_, err := s.stageFamilyTask(ctx, head.root, target, head.lease.Owner, head.lease.Generation)
		return true, err
	}
	if receipt.Claim == (gocql.UUID{}) || terminalTaskStatus(receipt.Status) || receipt.ExpiresMS > head.now.UnixMilli() {
		return false, nil
	}
	if receipt.Node != target || receipt.Generation > head.lease.Generation || receipt.Project != head.project || receipt.Runner != head.runner {
		return false, runnertaskstore.ErrTaskConflict
	}
	// A lost lease after the shell started is ambiguous. Retain the
	// original task and wait for an explicit rerun decision.
	if receipt.StartedMS != 0 {
		state.Status, state.Error, state.FinishedAt = "failed", "Runner 租约到期，脚本结果未确认", head.now
	} else {
		if state.Attempt == math.MaxInt32 {
			return false, runnertaskstore.ErrTaskConflict
		}
		state.Attempt++
		state.StartedAt = head.now
	}
	run.Events = append(run.Events, domain.RunEvent{ID: "runner-lease-expired:" + id, RunID: run.ID, NodeID: state.NodeID,
		Type: "runner.lease_expired", Message: fmt.Sprintf("Runner 执行轮次 %d 的租约已到期", target.Attempt), Timestamp: head.now})
	if head.version == math.MaxInt64 || run.Revision == math.MaxInt {
		return false, runstore.ErrRunDecisionStale
	}
	run.Revision++
	run.UpdatedAt = laterTime(run.UpdatedAt, head.now)
	graph, err := encodeRunGraphPayload(run, false, true)
	if err != nil {
		return false, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	batch := s.batch(ctx)
	s.guard(batch, head, op)
	s.updateGraph(batch, head.root, run.ID, graph)
	batch.Query("UPDATE "+s.table+" SET payload=? WHERE root_id=? AND kind=? AND entry_id=? IF payload=?"+string(expiredLease),
		raw, head.root, runFamilyTaskKind, id, raw)
	applied, err := s.apply(batch)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrRunCommitUnknown, err)
	}
	if !applied {
		return false, runstore.ErrRunDecisionStale
	}
	return true, nil
}
