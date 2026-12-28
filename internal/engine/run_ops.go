package engine

import (
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"
)

func (e *Engine) persistControlDecision(runID string, r domain.Run, afterCommit func()) error {
	if r.Status == "running" {
		r.CancelRequested = false
		r.PauseRequested = false
	}
	if err := controlDecisionError(e.runLifecycle.PutRunAtRevision(r, r.Revision)); err != nil {
		return err
	}
	if afterCommit != nil {
		afterCommit()
	}
	e.publish(runID)
	if current, ok := e.runLifecycle.RunState(runID); ok && current.Status == "queued" {
		e.PromoteQueuedRunsAsync()
		return nil
	}
	if e.executes() {
		e.resume(runID)
		return nil
	}
	if r.OwnerInstanceID != "" {
		_ = e.runLifecycle.ReleaseRunLease(runID, r.OwnerInstanceID, r.Generation)
	}
	return nil
}

func controlDecisionError(err error) error {
	switch {
	case errors.Is(err, runstore.ErrRunDecisionStale):
		return staleNodeDecision()
	case errors.Is(err, runstore.ErrRunCancelPending):
		return apperr.New(apperr.Conflict, "运行正在取消，请等待取消完成")
	default:
		return err
	}
}

func (e *Engine) Cancel(runID string) error {
	cancelled, err := e.runLifecycle.CancelQueuedRun(runID)
	if err != nil {
		return err
	}
	if cancelled {
		e.publish(runID)
		e.PromoteQueuedRunsAsync()
		return nil
	}
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if !isLiveStatus(r.Status) {
		if domain.TerminalRunStatus(r.Status) && r.HasActiveNode() {
			e.forceTerminate(runID, "cancelled", "流水线已取消")
			return nil
		}
		return fmt.Errorf("run is not active")
	}
	r, err = e.runLifecycle.RequestRunCancel(runID)
	if err != nil {
		return err
	}
	full, _ := e.runLifecycle.RunState(runID)
	for _, childID := range childRunIDs(full) {
		if child, ok := e.runLifecycle.RunState(childID); ok && isLiveStatus(child.Status) {
			_ = e.Cancel(childID)
		}
	}
	if err := e.cancelRunnerTasksForRun(runID); err != nil {
		return fmt.Errorf("cancel runner tasks: %w", err)
	}
	e.publish(runID)
	// A waiting Run has no active process to acknowledge the request. Settle it
	// synchronously so approval/pause records can always be cancelled from the
	// control-plane-only API process.
	if r.Status == "waiting" {
		e.forceTerminate(runID, "cancelled", "流水线已取消")
		return nil
	}
	if e.Interrupt(runID) {
		return nil
	}
	e.notifyRunControl(runID)
	// No scheduler goroutine owns this process. A live foreign lease means the
	// owning worker was notified (and will also see the flag on lease renew).
	if r.OwnerInstanceID != "" && r.LeaseUntil.After(time.Now().UTC()) && !e.ownsRun(r) {
		return nil
	}
	r, err = e.acquireLease(r)
	if err != nil {
		return nil
	}
	e.settleOrphan(runID, "运行已被手动终止（调度协程不存在，可能由服务重启导致）")
	_ = e.runLifecycle.ReleaseRunLease(runID, e.instanceID, r.Generation)
	return nil
}

// Pause interrupts the active node without finalising the Run or destroying
// its workspace. The worker settles at a human decision point where an
// operator can add context and continue the interrupted node.
func (e *Engine) Pause(runID string) error {
	r, err := e.runLifecycle.RequestRunPause(runID)
	if err != nil {
		return controlDecisionError(err)
	}
	full, _ := e.runLifecycle.RunState(runID)
	for _, childID := range childRunIDs(full) {
		if child, ok := e.runLifecycle.RunState(childID); ok && child.Status == "running" {
			_ = e.Pause(childID)
		}
	}
	if err := e.cancelRunnerTasksForRun(runID); err != nil {
		return fmt.Errorf("pause runner tasks: %w", err)
	}
	e.publish(runID)
	if e.Interrupt(runID) {
		return nil
	}
	e.notifyRunControl(runID)
	if r.OwnerInstanceID != "" && r.LeaseUntil.After(time.Now().UTC()) && !e.ownsRun(r) {
		return nil
	}
	r, err = e.acquireLease(r)
	if err != nil {
		return nil
	}
	e.pauseAt(runID, r.Generation, "运行已由用户暂停")
	_ = e.runLifecycle.ReleaseRunLease(runID, e.instanceID, r.Generation)
	return nil
}

func (e *Engine) Approve(runID, nodeID, humanContext string, expected ...NodeExpectation) error {
	return e.ApproveAs(runID, nodeID, humanContext, 0, "", expected...)
}

// ApproveAs records the authenticated approver with the node version in the
// same durable transition as the decision.
func (e *Engine) ApproveAs(runID, nodeID, humanContext string, userID int64, login string, expected ...NodeExpectation) error {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if e.executes() && e.workspaceBlocked(r) {
		return fmt.Errorf("run %s 的工作区绑定在 %s:%s，请在绑定实例上审批（或清理该 run 的 workspace 绑定后重试）", runID, r.WorkspaceHost, r.WorkspaceRoot)
	}
	if e.executes() {
		var err error
		r, err = e.acquireLease(r)
		if err != nil {
			return err
		}
	}
	if err := checkControlDecision(r, expected); err != nil {
		return err
	}
	if err := e.checkGongfengIssue(r); err != nil {
		return err
	}
	n := r.Nodes[nodeID]
	if n == nil || n.Status != "waiting_approval" {
		return fmt.Errorf("node is not waiting for approval")
	}
	artifactStart := len(r.Artifacts)
	n.Status = "succeeded"
	n.FinishedAt = time.Now().UTC()
	note := recordHumanContext(&r, nodeID, "人工批准继续", humanContext)
	decision := "# Approval\n\nApproved by a human gate.\n"
	n.Approval = nil
	if login != "" {
		n.Approval = &domain.NodeApproval{
			UserID: userID, Login: login, Attempt: n.Attempt, ReworkCount: n.ReworkCount,
		}
		decision += fmt.Sprintf("\nApprover: %q (user %d)\n\nAttempt: %d\nRework count: %d\n",
			login, userID, n.Attempt, n.ReworkCount)
	}
	if note != "" {
		decision += "\n" + note + "\n"
	}
	appendArtifact(&r, nodeID, n.Attempt, "decision", "decision.md", "text/markdown", []byte(decision))
	e.event(&r, nodeID, "gate.approved", "人工门禁已通过")
	appendControlTelemetry(&r, nodeID, "gate.approved", "人工门禁已通过")
	r.Status = "running"
	if !e.executes() && strings.HasPrefix(runID, runstore.NativeRunnerChildRunPrefix) {
		if approvals, ok := e.runLifecycle.(runstore.DetachedChildGateApprovals); ok {
			if n.Approval == nil || n.Approval.UserID <= 0 {
				return apperr.New(apperr.Forbidden, "子流程审批需要已认证的审批人")
			}
			decision := runstore.DetachedChildGateApproval{
				RunID: runID, NodeID: nodeID, Revision: r.Revision, Generation: r.Generation,
				Approver: *n.Approval, HumanContext: r.HumanContext, Artifacts: r.Artifacts[artifactStart:],
				Event: r.Events[len(r.Events)-1], Telemetry: r.Telemetry[len(r.Telemetry)-1],
			}
			if err := controlDecisionError(approvals.ApproveDetachedChildGate(decision)); err != nil {
				return err
			}
			e.publish(runID)
			return nil
		}
	}
	return e.persistControlDecision(runID, r, nil)
}

// Pass marks a failed (or paused) node as succeeded so downstream can
// continue without re-executing it. Operators use this after onFailure=fail,
// when reject reworks are exhausted, or when a hard script is paused
// mid-execution and retrying from scratch won't help (e.g. an environment
// problem) — hard scripts can otherwise stall a run forever.
func (e *Engine) Pass(runID, nodeID, humanContext string, expected ...NodeExpectation) error {
	if err := e.pass(runID, nodeID, humanContext, expected...); err != nil {
		return err
	}
	e.resumeParentAfterChildRecovery(runID)
	return nil
}

func (e *Engine) pass(runID, nodeID, humanContext string, expected ...NodeExpectation) error {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if e.executes() && e.workspaceBlocked(r) {
		return fmt.Errorf("run %s 的工作区绑定在 %s:%s，请在绑定实例上通过该节点（或清理该 run 的 workspace 绑定后重试）", runID, r.WorkspaceHost, r.WorkspaceRoot)
	}
	if e.executes() {
		var err error
		r, err = e.acquireLease(r)
		if err != nil {
			return err
		}
	}
	if err := checkControlDecision(r, expected); err != nil {
		return err
	}
	if err := e.checkGongfengIssue(r); err != nil {
		return err
	}
	if nodeID == "" {
		nodeID = resumeNodeID(r)
	}
	n := r.Nodes[nodeID]
	if n == nil {
		return fmt.Errorf("pass node not found")
	}
	// A hard script parked at waiting_approval because a human paused the
	// run mid-execution (see nodeCancelled/pauseAt) can also be passed
	// manually: resuming would just re-run the script from scratch, which
	// doesn't help when it's stuck on something a retry can't fix.
	pausedScript := r.Status == "waiting" && r.PauseRequested && n.Status == "waiting_approval"
	if !pausedScript {
		if isLiveStatus(r.Status) {
			return fmt.Errorf("run is still active")
		}
		if r.Status != "failed" || n.Status != "failed" {
			return fmt.Errorf("only a failed node on a failed run can be passed")
		}
	}
	wf := e.workflowForRun(r)
	var def domain.WorkflowNode
	found := false
	for _, node := range wf.Nodes {
		if node.ID == nodeID {
			def, found = node, true
			break
		}
	}
	if !found || !isScriptNode(def) {
		return fmt.Errorf("only a failed script node can be passed")
	}
	n.Status = "succeeded"
	n.FinishedAt = time.Now().UTC()
	n.Activity = "人工通过，未重新执行"
	note := recordHumanContext(&r, nodeID, "人工通过该节点，继续下游", humanContext)
	decisionReason := "after the node failed"
	if pausedScript {
		decisionReason = "while the run was paused mid-execution"
	}
	decision := fmt.Sprintf("# Pass\n\nManually passed by a human %s.\n", decisionReason)
	if note != "" {
		decision += "\n" + note + "\n"
	}
	appendArtifact(&r, nodeID, n.Attempt, "decision", "decision.md", "text/markdown", []byte(decision))
	e.event(&r, nodeID, "node.passed", "人工通过该节点，继续下游")
	appendControlTelemetry(&r, nodeID, "node.passed", "人工通过该节点，继续下游")
	r.CancelRequested = false
	r.PauseRequested = false
	r.Status = "running"
	return e.persistControlDecision(runID, r, func() { markRunRelationsRunning(e.repo, r) })
}

func (e *Engine) Reject(runID string, req domain.RejectRequest, expected ...NodeExpectation) error {
	return e.reject(runID, req, expected, nil, "")
}

func (e *Engine) SupportsGateRejection() bool {
	_, ok := e.runLifecycle.(runstore.GateRejections)
	return e.fixedRunnerRuntime && ok
}

// RejectApprovalAs is the fixed Runner action for a displayed approval attempt.
func (e *Engine) RejectApprovalAs(runID string, req domain.RejectRequest, actor domain.User, allowlistedAdmin bool) error {
	if !e.SupportsGateRejection() {
		return ErrFixedRunnerFeatureUnavailable
	}
	if actor.ID <= 0 || actor.LoginName == "" {
		return apperr.New(apperr.Forbidden, "请先登录")
	}
	if req.NodeID == "" || req.Expected == nil || req.Expected.Status != "waiting_approval" ||
		req.Expected.Attempt <= 0 || req.Expected.ReworkCount < 0 {
		return apperr.New(apperr.Invalid, "退回操作必须包含当前待审批节点的具体尝试")
	}
	rejection := runstore.GateRejection{NodeID: req.NodeID, TargetID: req.TargetID, Expected: *req.Expected,
		ActorID: actor.ID, AllowlistedAdmin: allowlistedAdmin}
	return e.reject(runID, req, nil, &rejection, actor.LoginName)
}

func (e *Engine) reject(runID string, req domain.RejectRequest, expected []NodeExpectation, rejection *runstore.GateRejection, login string) error {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if e.executes() && e.workspaceBlocked(r) {
		return fmt.Errorf("run %s 的工作区绑定在 %s:%s，请在绑定实例上打回（或清理该 run 的 workspace 绑定后重试）", runID, r.WorkspaceHost, r.WorkspaceRoot)
	}
	if rejection == nil && e.executes() {
		var err error
		r, err = e.acquireLease(r)
		if err != nil {
			return err
		}
	}
	if err := checkControlDecision(r, expected); err != nil {
		return err
	}
	if err := e.checkGongfengIssue(r); err != nil {
		return err
	}
	wf := e.workflowForRun(r)
	if wf.ID == "" && r.WorkflowID != "" {
		return fmt.Errorf("workflow not found")
	}
	target := req.TargetID
	if rejection != nil {
		gate := r.Nodes[req.NodeID]
		if !rejection.Matches(r, gate) {
			return staleNodeDecision()
		}
		target = rejection.Target(r.WorkflowSnapshot)
		if target == "" {
			return apperr.New(apperr.Invalid, "待审批节点没有匹配的上游返工目标")
		}
		decision := fmt.Sprintf("# Rework\n\nRejected by %q (user %d).\n\nAttempt: %d\nRework count: %d\nReturn to: %s\n",
			login, rejection.ActorID, gate.Attempt, gate.ReworkCount, target)
		if gate.Provider != "" || gate.Model != "" {
			decision += fmt.Sprintf("Provider: %q\nModel: %q\n", gate.Provider, gate.Model)
		}
		if note := composeHumanFeedback(req.Reason, req.Context); note != "" {
			decision += "\n" + note + "\n"
		}
		appendArtifact(&r, req.NodeID, gate.Attempt, "decision", "decision.md", "text/markdown", []byte(decision))
	} else if target == "" {
		for _, n := range wf.Nodes {
			if n.ID == req.NodeID {
				target = n.RejectTo
			}
		}
	}
	if target == "" {
		return fmt.Errorf("reject target is required")
	}
	if r.Nodes[target] == nil {
		return fmt.Errorf("reject target not found")
	}
	for _, n := range wf.Nodes {
		if n.ID == req.NodeID && n.MaxReworks > 0 && r.Nodes[target].ReworkCount >= n.MaxReworks {
			return fmt.Errorf("rework limit reached")
		}
	}
	reset := descendants(wf, target)
	reset[target] = true
	e.overlayLatestNodeBindings(&r, reset)
	var stale []string
	interrupted := map[string]bool{}
	for id := range reset {
		if nr := r.Nodes[id]; nr != nil {
			stale = append(stale, nr.ChildRunID)
			if nr.Status == "running" || nr.Status == "pending_input" {
				// A parallel sibling still running inside the reset range: its
				// attempt is abandoned, and the rerun must count as a new attempt
				// rather than continue the interrupted one.
				interrupted[id] = true
				nr.Activity = ""
			}
			nr.Status = "pending"
			nr.Error = ""
			nr.Output = ""
			nr.ChildRunID = ""
			nr.FinishedAt = time.Time{}
			if rejection != nil {
				nr.Approval = nil
			}
			if id == target {
				nr.ReworkCount++
				nr.Feedback = recordHumanContext(&r, req.NodeID, req.Reason, req.Context)
			} else {
				nr.Feedback = ""
			}
		}
	}
	e.event(&r, req.NodeID, "gate.rejected", fmt.Sprintf("打回到 %s：%s", target, req.Reason))
	appendControlTelemetry(&r, req.NodeID, "gate.rejected", fmt.Sprintf("打回到 %s：%s", target, req.Reason))
	r.Status = "running"
	if rejection != nil {
		store := e.runLifecycle.(runstore.GateRejections)
		if err := controlDecisionError(store.PutGateRejectionAtRevision(r, r.Revision, *rejection)); err != nil {
			return err
		}
		e.cancelLiveChildRuns(stale)
		e.publish(runID)
		if e.executes() {
			e.resume(runID)
			e.wakeRunClaimLoop()
		}
	} else if err := e.persistControlDecision(runID, r, func() {
		e.cancelLiveChildRuns(stale)
	}); err != nil {
		return err
	}
	e.cancelNodeExecutions(runID, interrupted)
	return nil
}

// Retry reopens a stopped workflow from a selected
// node while preserving the original run, succeeded upstream nodes, and their
// frozen artifacts. Succeeded runs may already have a cleaned workspace; those
// are revived so the operator can adjust context and replay from a node.
// A manual retry grants exactly one extra attempt when the node has exhausted
// its configured automatic attempts. Empty nodeID resumes from the interrupted node.
func (e *Engine) Retry(runID, nodeID, reason, humanContext string, expected ...NodeExpectation) error {
	return e.RetryContext(context.Background(), runID, nodeID, reason, humanContext, expected...)
}

// RetryContext reuses the caller's workspace lease while restoring a reclaimed run.
func (e *Engine) RetryContext(ctx context.Context, runID, nodeID, reason, humanContext string, expected ...NodeExpectation) error {
	if err := e.retryContext(ctx, runID, nodeID, reason, humanContext, "", expected...); err != nil {
		return err
	}
	e.resumeParentAfterChildRecoveryContext(ctx, runID)
	return nil
}

// ShouldDeferRestoreUntilAdmitted avoids opening a reclaimed checkout for a
// run likely to queue. Execution rechecks the cleanup marker after admission.
func (e *Engine) ShouldDeferRestoreUntilAdmitted(run domain.Run) bool {
	if run.WorkspaceCleanedAt.IsZero() {
		return false
	}
	queued, err := e.runWouldQueueOnAdmission(run)
	return err == nil && queued
}

// cancelLiveChildRuns stops child LOOP runs whose parent node was reset and no
// longer references them, so they neither keep working nor hold a workspace.
// Callers hold stateMu and Cancel settles through updateRun, which takes it
// too, so the cancellation runs once the caller has released the lock.
func (e *Engine) cancelLiveChildRuns(ids []string) {
	live := make([]string, 0, len(ids))
	for _, id := range ids {
		if id != "" {
			live = append(live, id)
		}
	}
	if len(live) == 0 {
		return
	}
	go func() {
		for _, id := range live {
			if child, ok := e.runLifecycle.RunState(id); ok && isLiveStatus(child.Status) {
				_ = e.Cancel(id)
			}
		}
	}()
}

// resumeParentAfterChildRecovery lets a parent that failed because of this
// child LOOP run continue once the child is retried or passed: the parent
// replays its LOOP node and follows the recovered child instead of starting a
// new one.
func (e *Engine) resumeParentAfterChildRecovery(childID string) {
	e.resumeParentAfterChildRecoveryContext(context.Background(), childID)
}

func (e *Engine) resumeParentAfterChildRecoveryContext(ctx context.Context, childID string) {
	child, ok := e.runLifecycle.RunState(childID)
	if !ok {
		return
	}
	parentID := strings.TrimSpace(child.ExecutionContext.ParentRunID)
	nodeID := strings.TrimSpace(child.ExecutionContext.ParentNodeID)
	if parentID == "" || nodeID == "" {
		return
	}
	parent, ok := e.runLifecycle.RunState(parentID)
	if !ok || parent.Status != "failed" {
		return
	}
	nr := parent.Nodes[nodeID]
	if nr == nil || nr.ChildRunID != childID || nr.Status != "failed" {
		return
	}
	pointsAtChild := false
	for _, node := range parent.WorkflowSnapshot.Nodes {
		if node.ID == nodeID {
			pointsAtChild = strings.TrimSpace(node.SOPWorkflowID) == child.WorkflowID
		}
	}
	if !pointsAtChild {
		return
	}
	if err := e.retryContext(ctx, parentID, nodeID, "子 LOOP "+childID+" 已恢复，父流程重新接上", "", childID); err != nil {
		log.Printf("resume parent %s after child %s recovery: %v", parentID, childID, err)
		return
	}
	e.resumeParentAfterChildRecoveryContext(ctx, parentID)
}

func (e *Engine) retryContext(ctx context.Context, runID, nodeID, reason, humanContext, keepChildRunID string, expected ...NodeExpectation) error {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if domain.TerminalRunStatus(r.Status) {
		if err := e.runLifecycle.RequireRunRestartable(runID); err != nil {
			return err
		}
	}
	if e.executes() && e.workspaceBlocked(r) {
		return fmt.Errorf("run %s 的工作区绑定在 %s:%s，请在绑定实例上重试（或清理该 run 的 workspace 绑定后重试）", runID, r.WorkspaceHost, r.WorkspaceRoot)
	}
	if e.executes() {
		var err error
		r, err = e.acquireLease(r)
		if err != nil {
			return err
		}
	}
	if err := checkControlDecision(r, expected); err != nil {
		return err
	}
	if err := e.checkGongfengIssue(r); err != nil {
		return err
	}
	var legacyWorkflow domain.WorkflowDefinition
	if r.WorkflowSnapshot.ID == "" && len(r.WorkflowSnapshot.Nodes) == 0 && r.WorkflowID != "" {
		legacyWorkflow = e.workflowForRun(r)
		if legacyWorkflow.ID == "" {
			return fmt.Errorf("workflow not found")
		}
		r.WorkflowSnapshot = legacyWorkflow
	}
	explicitNode := nodeID != ""
	if nodeID == "" {
		nodeID = resumeNodeID(r)
	}
	if r.Nodes[nodeID] == nil {
		return fmt.Errorf("retry node not found")
	}
	if len(r.WorkflowSnapshot.Nodes) > 0 {
		found := false
		for _, node := range r.WorkflowSnapshot.Nodes {
			if node.ID == nodeID {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("retry node is not in the current LOOP")
		}
	}
	nodeStatus := r.Nodes[nodeID].Status
	waitingRetry := r.Status == "waiting" && nodeStatus == "waiting_approval"
	replaySucceeded := r.Status == "succeeded"
	if r.Status == "running" || r.HasActiveNode() {
		return fmt.Errorf("run is still active")
	}
	if r.Status != "waiting" && r.Status != "failed" && r.Status != "cancelled" && !replaySucceeded {
		return fmt.Errorf("only failed, cancelled, waiting, or succeeded replay decisions can be resumed")
	}
	if explicitNode && !replayUpstreamSucceeded(r, nodeID) {
		return fmt.Errorf("cannot replay node %s: an upstream node has not succeeded", nodeID)
	}
	cleaned := !r.WorkspaceCleanedAt.IsZero()
	if !explicitNode && !replaySucceeded && (r.Status == "cancelled" || cleaned && !e.hasSavedWorkspaceCheckpoint(runID)) {
		return fmt.Errorf("run workspace has been cleaned or scheduled for cleanup; this run can no longer be retried")
	}
	if err := e.validateExecutionReconnect(r, nodeID); err != nil {
		return err
	}
	deferRestore := e.ShouldDeferRestoreUntilAdmitted(r)
	if cleaned && !deferRestore {
		if err := e.restoreCheckpointBeforeExecution(ctx, r); err != nil {
			return err
		}
		r, _ = e.runLifecycle.RunState(runID)
		if r.WorkflowSnapshot.ID == "" && legacyWorkflow.ID != "" {
			r.WorkflowSnapshot = legacyWorkflow
		}
		if err := e.workspaces().ResetRunWorkspaceCleanup(runID); err != nil {
			return err
		}
		r.WorkspaceCleanedAt = time.Time{}
		if e.executes() {
			e.discardRetrySandbox(r)
		}
	}
	for i := range r.WorkflowSnapshot.Nodes {
		n := &r.WorkflowSnapshot.Nodes[i]
		if n.ID == nodeID && n.MaxAttempts <= r.Nodes[nodeID].Attempt {
			n.MaxAttempts = r.Nodes[nodeID].Attempt + 1
		}
	}
	if strings.TrimSpace(reason) == "" {
		if waitingRetry {
			reason = "对话轮次用尽后人工确认重试"
		} else if replaySucceeded || explicitNode {
			// The chatbot's retry card names the failed node without a
			// reason; falling back to "从中断处继续" there would label the
			// event "从指定节点重跑：从中断处继续".
			reason = "从指定节点重跑"
		} else {
			reason = "从中断处继续"
		}
	}
	reset := descendants(r.WorkflowSnapshot, nodeID)
	reset[nodeID] = true
	if e.executes() && !deferRestore && len(reset) >= len(r.WorkflowSnapshot.Nodes) {
		// Replaying the whole LOOP against the previous attempt's container
		// inherits whatever that attempt broke or filled up, and the container
		// would otherwise survive until the run finally succeeds. Dropping the
		// handle first releases the workspace flock so the removal is safe;
		// ensureStarted rebuilds a clean container on the next exec.
		e.discardRetrySandbox(r)
	}
	// Parallel branches stopped together with this one by a cancel are not
	// failures of their own: resume them as well, or nothing would schedule
	// them again and the run would never settle. This happens after the
	// whole-LOOP check above so reviving siblings never discards the checkout.
	var revived []string
	for _, node := range r.WorkflowSnapshot.Nodes {
		if reset[node.ID] {
			continue
		}
		if nr := r.Nodes[node.ID]; nr != nil && nr.Status == "cancelled" {
			revived = append(revived, node.Name)
			reset[node.ID] = true
			for id := range descendants(r.WorkflowSnapshot, node.ID) {
				reset[id] = true
			}
		}
	}
	e.overlayLatestNodeBindings(&r, reset)
	for _, node := range r.WorkflowSnapshot.Nodes {
		if node.ID == nodeID && isScriptNode(node) {
			humanContext = ""
			break
		}
	}
	note := recordHumanContext(&r, nodeID, reason, humanContext)
	var stale []string
	for id := range reset {
		if nr := r.Nodes[id]; nr != nil {
			if nr.ChildRunID != keepChildRunID {
				stale = append(stale, nr.ChildRunID)
			}
			nr.Status = "pending"
			nr.Error = ""
			nr.Output = ""
			nr.ChildRunID = ""
			if id == nodeID {
				nr.ChildRunID = keepChildRunID
			}
			nr.FinishedAt = time.Time{}
			if id == nodeID {
				nr.Feedback = note
			} else {
				nr.Feedback = ""
			}
		}
	}
	retryLabel := "从中断处继续"
	if explicitNode {
		retryLabel = "从指定节点重跑"
	}
	e.event(&r, nodeID, "node.retry_requested", labelRetryMessage(retryLabel, note))
	if len(revived) > 0 {
		e.event(&r, "", "node.retry_requested", "一并恢复被取消的并行分支："+strings.Join(revived, "、"))
	}
	appendControlTelemetry(&r, nodeID, "node.retry_requested", labelRetryMessage(retryLabel, reason))
	r.CancelRequested = false
	r.PauseRequested = false
	r.Status = "running"
	return e.persistControlDecision(runID, r, func() {
		markRunRelationsRunning(e.repo, r)
		e.cancelLiveChildRuns(stale)
	})
}

func (e *Engine) discardRetrySandbox(run domain.Run) {
	if err := e.releaseRunEnvironment(run.ID, false); err != nil {
		log.Printf("discard run sandbox %s: %v", run.ID, err)
	}
	// Frozen native runs have no Docker container on the platform.
	// Keep cleanup by container name for Docker and older runs without a snapshot.
	if spec := run.WorkflowSnapshot.SandboxSnapshot; spec == nil || spec.Profile.Driver == "docker" {
		e.sandboxes.DiscardRunContainer(context.Background(), run.ID)
	}
}

// labelRetryMessage prefixes a retry note with how the run was resumed. The
// web and chatbot send that same wording as the reason, and Retry falls back
// to it when none is given, so a note that already opens with the label is
// kept as is rather than reading "从中断处继续：从中断处继续".
func labelRetryMessage(label, note string) string {
	note = strings.TrimSpace(note)
	if note == label || strings.HasPrefix(note, label+"\n") {
		return note
	}
	return label + "：" + note
}

// ResumePaused continues every node interrupted by an operator pause. It is a
// separate operation from Retry so ordinary approval gates remain untouched.
// Child LOOP runs paused together with the parent are resumed with it.
// Children resume immediately when the parent still holds its slot. After
// idle reclaim, the parent resumes them once it is admitted again.
func (e *Engine) ResumePaused(runID, humanContext string, expected ...NodeExpectation) error {
	return e.ResumePausedContext(context.Background(), runID, humanContext, expected...)
}

// ResumePausedContext retains workspace ownership while restoring a paused LOOP.
func (e *Engine) ResumePausedContext(ctx context.Context, runID, humanContext string, expected ...NodeExpectation) error {
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if err := checkControlDecision(r, expected); err != nil {
		return err
	}
	if r.Status == "waiting" && r.PauseRequested {
		for _, nr := range r.Nodes {
			if !isUserPausedNode(nr) || nr.ChildRunID == "" {
				continue
			}
			child, ok := e.runLifecycle.RunState(nr.ChildRunID)
			if !ok || !child.PauseRequested {
				continue
			}
			switch child.Status {
			case "running":
				return fmt.Errorf("子 LOOP %s 仍在停止当前任务，请稍后再继续", child.ID)
			case "waiting":
				if !resumeChildrenAfterAdmission(r) {
					if err := e.ResumePausedContext(ctx, child.ID, humanContext); err != nil {
						return fmt.Errorf("继续子 LOOP %s：%w", child.ID, err)
					}
				}
			}
		}
	}
	if !e.ShouldDeferRestoreUntilAdmitted(r) {
		if err := e.RestoreConversationWorkspaceIfNeeded(ctx, runID); err != nil {
			return err
		}
	}
	return e.resumePaused(runID, humanContext, expected...)
}

func resumeChildrenAfterAdmission(run domain.Run) bool {
	return run.AdmissionState == "released" || run.AdmissionState == "unstarted" || !run.WorkspaceCleanedAt.IsZero()
}

const resumePausedChildActivity = "等待继续子 LOOP"

// legacyResumePausedChildActivity is the same marker stored before the LOOP
// rename. A parent paused on that build still resumes its child.
const legacyResumePausedChildActivity = "等待继续子 SOP"

func isResumePausedChildActivity(activity string) bool {
	return activity == resumePausedChildActivity || activity == legacyResumePausedChildActivity
}

// childRunIDs lists the child LOOP runs referenced by the run's LOOP nodes.
func childRunIDs(r domain.Run) []string {
	ids := make([]string, 0)
	for _, nr := range r.Nodes {
		if nr != nil && nr.ChildRunID != "" {
			ids = append(ids, nr.ChildRunID)
		}
	}
	sort.Strings(ids)
	return ids
}

// DispatchRunSettled requires both a terminal graph and stopped Runner work.
// Cancel may set a run flag before the remote process has acknowledged it.
func (e *Engine) DispatchRunSettled(run domain.Run) (bool, error) {
	checked := map[string]bool{}
	var visit func(domain.Run) (bool, error)
	visit = func(current domain.Run) (bool, error) {
		if current.ID == "" || !domain.TerminalRunStatus(current.Status) || current.HasActiveNode() {
			return false, nil
		}
		if checked[current.ID] {
			return true, nil
		}
		checked[current.ID] = true
		outstanding, err := e.runnerTaskStore.OutstandingDispatchRunnerWork(current.ID)
		if err != nil || outstanding {
			return false, err
		}
		stored, err := e.runLifecycle.DispatchChildRunIDs(current.ID)
		if err != nil {
			return false, err
		}
		for _, childID := range append(childRunIDs(current), stored...) {
			child, err := e.runLifecycle.RunWithNodes(childID)
			if err != nil {
				return false, err
			}
			settled, err := visit(child)
			if err != nil || !settled {
				return false, err
			}
		}
		return true, nil
	}
	return visit(run)
}

func (e *Engine) resumePaused(runID, humanContext string, expected ...NodeExpectation) error {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if err := checkControlDecision(r, expected); err != nil {
		return err
	}
	if r.Status != "waiting" || !r.PauseRequested {
		return fmt.Errorf("run is not paused")
	}
	if e.executes() && e.workspaceBlocked(r) {
		return fmt.Errorf("run %s 的工作区绑定在 %s:%s，请在绑定实例上继续", runID, r.WorkspaceHost, r.WorkspaceRoot)
	}
	activeRunnerTasks, err := e.runnerTaskStore.ActiveRunnerTasksForRun(runID)
	if err != nil {
		return fmt.Errorf("check runner tasks: %w", err)
	}
	if len(activeRunnerTasks) > 0 {
		return apperr.New(apperr.Conflict, "执行机器仍在停止当前任务，请等待远端进程退出后再继续").With("code", "runner_stopping")
	}
	paused := make([]string, 0)
	for id, nr := range r.Nodes {
		if isUserPausedNode(nr) {
			paused = append(paused, id)
		}
	}
	// Returning from group mode deliberately leaves a pending LOOP node, rather
	// than an interrupted worker. Recognize that explicit checkpoint, including
	// records created before this fix, without approving ordinary human gates.
	if len(paused) == 0 && !r.IsWorkspace() {
		for i := len(r.Events) - 1; i >= 0; i-- {
			ev := r.Events[i]
			if ev.Type == "group.sop_restored" {
				if nr := r.Nodes[ev.NodeID]; nr != nil && nr.Status == "pending" && nr.Activity == "切回 SOP，等待继续" && replayUpstreamSucceeded(r, ev.NodeID) {
					paused = append(paused, ev.NodeID)
				}
				break
			}
		}
	}
	if len(paused) == 0 {
		// Pause can land after the active step has already finished: the last
		// node succeeded and the scheduler exited, or group collaboration was
		// already idle. The pause flag is set, but no node is parked at
		// waiting_approval. Continue that graph instead of failing. Ordinary
		// human gates stay blocked — they are not a pause checkpoint.
		resumed, err := resumeUnpausedGraph(&r)
		if err != nil {
			return err
		}
		if !resumed {
			return fmt.Errorf("paused node not found")
		}
		if e.executes() && r.Status == "running" {
			r, err = e.acquireLease(r)
			if err != nil {
				return err
			}
		}
		message := "人工确认直接继续运行"
		if r.IsWorkspace() && r.Status == "waiting" {
			message = "继续自由协作"
		}
		e.event(&r, "", "run.resumed", message)
		appendControlTelemetry(&r, "", "run.resumed", message)
		return e.persistControlDecision(runID, r, func() {
			if r.Status == "running" {
				markRunRelationsRunning(e.repo, r)
			}
		})
	}
	if e.executes() {
		var err error
		r, err = e.acquireLease(r)
		if err != nil {
			return err
		}
	}
	sort.Strings(paused)
	nodes := make(map[string]domain.WorkflowNode, len(r.WorkflowSnapshot.Nodes))
	for _, node := range r.WorkflowSnapshot.Nodes {
		nodes[node.ID] = node
	}
	firstAgent := ""
	for _, id := range paused {
		if !isScriptNode(nodes[id]) {
			firstAgent = id
			break
		}
	}
	note := ""
	if firstAgent != "" && strings.TrimSpace(humanContext) != "" {
		note = recordHumanContext(&r, firstAgent, "", humanContext)
	}
	for _, id := range paused {
		nr := r.Nodes[id]
		restoredFeedback := ""
		if nr.Status == "pending" && nr.Activity == "切回 SOP，等待继续" {
			restoredFeedback = nr.Feedback
		}
		nr.Status = "pending"
		nr.Error = ""
		nr.Activity = ""
		if nr.ChildRunID != "" && resumeChildrenAfterAdmission(r) {
			nr.Activity = resumePausedChildActivity
		}
		nr.FinishedAt = time.Time{}
		nr.Feedback = ""
		nr.ResumeSessionID = ""
		if !isScriptNode(nodes[id]) {
			nr.Feedback = strings.TrimSpace(restoredFeedback + "\n" + note)
			nr.ResumeSessionID = strings.TrimSpace(nr.SessionID)
		}
	}
	r.CancelRequested = false
	r.PauseRequested = false
	r.Status = "running"
	message := "人工确认直接继续运行"
	if note != "" {
		message = "人工补充信息后继续运行"
	}
	e.event(&r, paused[0], "run.resumed", message)
	appendControlTelemetry(&r, paused[0], "run.resumed", message)
	return e.persistControlDecision(runID, r, func() { markRunRelationsRunning(e.repo, r) })
}

// RefreshRunSOP replaces a stopped Run's frozen graph with the latest
// published LOOP. Completed nodes with the same ID keep their outcomes, new
// nodes start pending, and the already materialised sandbox stays frozen.
func (e *Engine) RefreshRunSOP(runID string) error {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if r.Status == "running" || r.HasActiveNode() || (r.Status != "waiting" && !domain.TerminalRunStatus(r.Status)) {
		return fmt.Errorf("only a stopped run can update its LOOP")
	}
	if e.executes() {
		var err error
		r, err = e.acquireLease(r)
		if err != nil {
			return err
		}
	}
	latest, ok := e.latestWorkflowForRun(r)
	if !ok {
		return fmt.Errorf("workflow not found")
	}
	previousVersion, previousRevision := r.WorkflowSnapshot.Version, r.WorkflowSnapshot.Revision
	if r.WorkflowSnapshot.ID != "" && previousVersion == latest.Version && previousRevision == latest.Revision {
		return nil
	}
	// A graph/role update must not silently replace the environment underneath
	// an existing workspace. A new Run will pick up the latest sandbox asset.
	latest.SandboxProfileID = r.WorkflowSnapshot.SandboxProfileID
	latest.AutoSelectSandbox = r.WorkflowSnapshot.AutoSelectSandbox
	latest.SandboxSnapshot = r.WorkflowSnapshot.SandboxSnapshot
	latest, err := configureBaselineAlignCLI(latest)
	if err != nil {
		return err
	}
	latest, err = domain.AttachPreviewBuild(latest)
	if err != nil {
		return err
	}
	for _, node := range latest.Nodes {
		if r.Nodes[node.ID] == nil {
			r.Nodes[node.ID] = &domain.NodeRun{NodeID: node.ID, Status: "pending"}
		}
	}
	r.WorkflowSnapshot = latest
	message := fmt.Sprintf("已更新为最新 LOOP：v%d #%d → v%d #%d（保留当前运行环境）", previousVersion, previousRevision, latest.Version, latest.Revision)
	e.event(&r, "", "run.workflow_refreshed", message)
	appendControlTelemetry(&r, "", "run.workflow_refreshed", message)
	if err := e.runLifecycle.PutRun(r); err != nil {
		return err
	}
	e.publish(runID)
	return nil
}

func isUserPausedNode(nr *domain.NodeRun) bool {
	return nr != nil && nr.Status == "waiting_approval" && strings.Contains(nr.Activity, "用户暂停")
}

// resumeUnpausedGraph clears a pause that did not interrupt a node.
// A human gate still blocks: resume must not approve it. Otherwise a finished
// LOOP goes back to the scheduler so it can settle, pending work continues,
// and an idle group returns to waiting for the next task.
func resumeUnpausedGraph(r *domain.Run) (bool, error) {
	if r == nil {
		return false, fmt.Errorf("run not found")
	}
	wf := r.WorkflowSnapshot
	if hasWaiting(wf, *r) {
		return false, nil
	}
	for _, n := range wf.Nodes {
		if r.Nodes[n.ID] == nil {
			return false, nil
		}
	}
	ready := readyNodes(wf, *r)
	r.CancelRequested = false
	r.PauseRequested = false
	if r.IsWorkspace() && len(ready) == 0 {
		r.Status = "waiting"
		return true, nil
	}
	if len(ready) > 0 || allSucceeded(wf, *r) || hasFailed(wf, *r) {
		r.Status = "running"
		return true, nil
	}
	return false, nil
}

func isScriptNode(node domain.WorkflowNode) bool {
	return node.Type == "script" || node.Type == "command"
}

func markRunRelationsRunning(st *repo.Store, r domain.Run) {
	if st == nil {
		return
	}
	if issueID := r.ExecutionContext.IssueID; issueID != "" {
		if issue, found := st.Issue(issueID); found && issue.Status != "done" && issue.Status != "closed" {
			issue.Status = "in_progress"
			issue.UpdatedAt = time.Now().UTC()
			_ = st.PutIssue(issue)
		}
	}
	if taskID := r.ExecutionContext.TaskID; taskID != "" {
		if task, found := st.Task(taskID); found {
			task.Status = "running"
			task.UpdatedAt = time.Now().UTC()
			_ = st.PutTask(task)
		}
	}
}

func (e *Engine) DeclineRetry(runID, nodeID string, expected ...NodeExpectation) error {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	r, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return fmt.Errorf("run not found")
	}
	if err := checkControlDecision(r, expected); err != nil {
		return err
	}
	n := r.Nodes[nodeID]
	if n == nil || n.Status != "waiting_approval" {
		return fmt.Errorf("node is not waiting for approval")
	}
	n.Status = "failed"
	if strings.TrimSpace(n.Error) == "" {
		n.Error = "对话轮次用尽，人工选择不重试"
	}
	n.Activity = "人工选择不重试"
	n.FinishedAt = time.Now().UTC()
	e.event(&r, nodeID, "agent.turns.declined", "人工选择不重试本节点")
	appendControlTelemetry(&r, nodeID, "agent.turns.declined", "人工选择不重试本节点")
	r.Status = "failed"
	if err := controlDecisionError(e.runLifecycle.PutRunAtRevision(r, r.Revision)); err != nil {
		return err
	}
	e.publish(runID)
	return nil
}

func (e *Engine) overlayLatestNodeBindings(r *domain.Run, nodeIDs map[string]bool) {
	if r == nil || len(nodeIDs) == 0 {
		return
	}
	latest, ok := e.latestWorkflowForRun(*r)
	if !ok {
		return
	}
	byID := map[string]domain.WorkflowNode{}
	for _, n := range latest.Nodes {
		byID[n.ID] = n
	}
	for i := range r.WorkflowSnapshot.Nodes {
		n := &r.WorkflowSnapshot.Nodes[i]
		if !nodeIDs[n.ID] {
			continue
		}
		src, ok := byID[n.ID]
		if !ok {
			continue
		}
		if n.AgentID != src.AgentID || n.ExecutorID != src.ExecutorID {
			delete(r.WorkflowSnapshot.ExecutorDefaults, n.ID)
		}
		n.AgentID, n.ExecutorID = src.AgentID, src.ExecutorID
		n.ArtifactOutputs = src.ArtifactOutputs
		n.OnFailure, n.RejectTo = src.OnFailure, src.RejectTo
		n.RetryStrategy, n.CarryOver = src.RetryStrategy, src.CarryOver
		if src.MaxAttempts > n.MaxAttempts {
			n.MaxAttempts = src.MaxAttempts
		}
		if src.MaxReworks > n.MaxReworks {
			n.MaxReworks = src.MaxReworks
		}
	}
	if latest.Version > r.WorkflowSnapshot.Version {
		r.WorkflowSnapshot.Version = latest.Version
	}
}

func resumeNodeID(r domain.Run) string {
	wf := r.WorkflowSnapshot
	order := make([]string, 0, len(wf.Nodes))
	for _, n := range wf.Nodes {
		order = append(order, n.ID)
	}
	if len(order) == 0 {
		for id := range r.Nodes {
			order = append(order, id)
		}
	}
	for _, id := range order {
		if nr := r.Nodes[id]; nr != nil && (nr.Status == "cancelled" || nr.Status == "failed") {
			return id
		}
	}
	ready := readyNodes(wf, r)
	if len(ready) > 0 {
		return ready[0].ID
	}
	// 兜底：选第一个尚未成功的节点（例如取消/中断后仍停留在 running 的节点）。
	// 这样即便历史遗留的 run 节点状态未收敛，也能定位到续跑目标，避免返回空。
	for _, id := range order {
		if nr := r.Nodes[id]; nr != nil && nr.Status != "succeeded" {
			return id
		}
	}
	return ""
}
