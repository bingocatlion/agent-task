// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	runFamilyWorkspaceKind = 5
	runFamilyWorkspaceKey  = "workspace"
)

// ReconcileHeldRunFamily resumes an already transferred command under its
// original Held ticket. It advances execution or runs terminal cleanup when
// bound to the current Worker's task store.
func (c *FixedAdmissionCoordinator) ReconcileHeldRunFamily(ctx context.Context, ticket FixedAdmissionTicket,
	worker string, ttl time.Duration, artifacts *ArtifactsRepo, tasks *RunnerTasksRepo,
) error {
	if artifacts == nil || !verifyRunTicket(ticket, FixedAdmissionHeld) || !validWorkerClaimOwner(worker) || ttl < time.Millisecond {
		return ErrRunFamilyHandoffConflict
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	actual, found, err := c.queue.ReadTicket(ctx, ticket.RunnerID, ticket.RunID)
	if err != nil || !found || actual != ticket {
		return err
	}
	_, receipt, err := c.runs.readRunFamilyHandoff(ctx, ticket.RunID)
	if err != nil {
		return err
	}
	if receipt.Slot != ticket {
		return ErrRunFamilyHandoffConflict
	}
	root, err := c.runs.ResumeRunFamilyHandoff(ctx, receipt.Handle)
	if err != nil {
		return err
	}
	if domain.TerminalRunStatus(root.Status) && tasks != nil {
		return c.reconcileFamilyCleanup(ctx, ticket, tasks)
	}
	if root.Status != "running" && !(root.Status == "waiting" && root.CancelRequested) || root.PauseRequested {
		return nil
	}
	families := c.runs.families
	head, acquired, err := families.acquireForReconcile(ctx, root.ID, worker, ttl)
	if err != nil || !acquired {
		return err
	}
	root, err = families.readGraph(ctx, head, root.ID)
	if err != nil {
		return familyTaskError(err)
	}
	if root.CancelRequested {
		_, err := families.reconcileFamilyCancellation(ctx, head, root, artifacts, 0)
		if errors.Is(err, runstore.ErrRunDecisionStale) {
			return nil
		}
		return err
	}
	if root.Status != "running" || root.PauseRequested {
		return nil
	}
	changed, err := families.reconcileResults(ctx, head, root, artifacts, 0)
	if err == nil && !changed {
		_, err = families.advanceFamilyGraph(ctx, head, root, 0)
	}
	if errors.Is(err, runstore.ErrRunDecisionStale) {
		return nil
	}
	return err
}

// acquireForReconcile never steals a live lease. Renewal is paced by the
// recorded deadline and deliberately goes through the same head CAS as writes.
func (s runFamilyAuthority) acquireForReconcile(ctx context.Context, root, worker string, ttl time.Duration) (runFamilyHead, bool, error) {
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, root)
		if err != nil {
			return runFamilyHead{}, false, familyTaskError(err)
		}
		if head.lease.Until.After(head.now) {
			if head.lease.Owner != worker {
				return runFamilyHead{}, false, nil
			}
			if head.lease.Until.Sub(head.now) > ttl/2 {
				return head, true, nil
			}
			if err := s.renewReconcileLease(ctx, head, ttl); err != nil {
				if errors.Is(err, runstore.ErrRunLeaseLost) {
					continue
				}
				return runFamilyHead{}, false, err
			}
		} else {
			if _, err := s.takeOver(ctx, root, worker, head.lease.Generation, ttl); err != nil {
				if errors.Is(err, runstore.ErrRunLeaseLost) {
					return runFamilyHead{}, false, nil
				}
				return runFamilyHead{}, false, err
			}
		}
	}
	return runFamilyHead{}, false, ErrRunCommitUnknown
}

func (s runFamilyAuthority) renewReconcileLease(ctx context.Context, head runFamilyHead, ttl time.Duration) error {
	if head.version == math.MaxInt64 {
		return runstore.ErrRunLeaseLost
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	next := deadlineMillis(head.now.Add(ttl))
	stmt := "UPDATE " + s.table + " SET version=?,operation_id=?,lease_until_ms=? WHERE root_id=? AND kind=? AND entry_id=?" +
		" IF version=? AND lease_owner=? AND lease_generation=?" + string(liveLease)
	applied, err := s.session.Query(stmt, head.version+1, op, next, head.root, runFamilyHeadKind, runFamilyHeadKey,
		head.version, head.lease.Owner, head.lease.Generation).
		WithContext(ctx).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).MapScanCAS(make(map[string]any))
	if err == nil {
		if applied {
			return nil
		}
		return runstore.ErrRunLeaseLost
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, readErr := s.readHead(proof, head.root)
	if readErr == nil && observed.lease.Owner == head.lease.Owner && observed.lease.Generation == head.lease.Generation &&
		observed.lease.Until.UnixMilli() >= next {
		return nil
	}
	return errors.Join(ErrRunCommitUnknown, err, readErr)
}

func (s runFamilyAuthority) reconcileResults(ctx context.Context, head runFamilyHead, run domain.Run, artifacts *ArtifactsRepo, depth int) (bool, error) {
	if depth > runstore.NativeRunnerChildMaxLineage {
		return false, runstore.ErrRunChildConflict
	}
	if run.Status != "running" || run.PauseRequested || run.CancelRequested {
		return false, nil
	}
	for _, definition := range run.WorkflowSnapshot.Nodes {
		state := run.Nodes[definition.ID]
		if state == nil || state.Status != "running" || state.Attempt < 1 {
			continue
		}
		switch {
		case definition.Type == "sop" && state.ChildRunID != "":
			attempt := runFamilyAttempt{Parent: run.ID, Node: definition.ID, Number: state.Attempt}
			child, err := s.readFamilyChild(ctx, head, run, attempt, state.ChildRunID, definition.SOPWorkflowID)
			if err != nil {
				return false, err
			}
			changed, err := s.reconcileResults(ctx, head, child, artifacts, depth+1)
			if changed || err != nil {
				return changed, err
			}
		case definition.Type == "script":
			changed, err := s.applyFamilyScriptResult(ctx, head, run, definition, state, artifacts, false)
			if changed || err != nil {
				return changed, err
			}
		}
	}
	return false, nil
}

func (s runFamilyAuthority) applyFamilyScriptResult(ctx context.Context, head runFamilyHead, run domain.Run,
	node domain.WorkflowNode, state *domain.NodeRun, artifacts *ArtifactsRepo, cancelling bool,
) (bool, error) {
	target := runFamilyTaskNode{RunID: run.ID, NodeID: node.ID, Attempt: state.Attempt}
	id, err := familyScriptTaskID(target)
	if err != nil {
		return false, err
	}
	receipt, raw, err := s.readFamilyTask(ctx, runFamilyTaskCandidate{Root: head.root, TaskID: id})
	if err != nil || !terminalTaskStatus(receipt.Status) {
		return false, err
	}
	if receipt.AppliedRevision != 0 || receipt.Node != target || receipt.Generation > head.lease.Generation {
		return false, runnertaskstore.ErrTaskConflict
	}
	task, err := s.familyTaskScope(ctx, head, receipt.runFamilyTaskCandidate)
	if err != nil {
		return false, err
	}
	task, err = receipt.taskSnapshot(task)
	if err != nil {
		return false, err
	}
	if task.CompletedAt == nil {
		return false, runnertaskstore.ErrTaskConflict
	}
	reported, missing, err := collectNativeScriptArtifacts(ctx, artifacts.artifactBlobManifest, run.ID, node, task, state.Attempt)
	if err != nil {
		return false, err
	}
	identity, err := s.pendingFamilyWorkspace(ctx, head, task)
	if err != nil {
		return false, err
	}
	priorCount := max(run.ArtifactCount, len(run.Artifacts))
	if run.Revision == math.MaxInt || head.version == math.MaxInt64 || len(reported) > math.MaxInt-priorCount {
		return false, runnertaskstore.ErrTaskConflict
	}
	status, message := fixedNativeResultStatus(task, missing)
	if cancelling {
		status, message = "cancelled", "已取消子流程脚本"
	}
	state.Status, state.Output, state.FinishedAt = status, boundedNativeResult(task.Result, 8<<10), *task.CompletedAt
	state.Error = ""
	if status != "succeeded" {
		state.Error = message
	}
	run.Artifacts = append(run.Artifacts, reported...)
	run.ArtifactCount = priorCount + len(reported)
	appendFixedNativeScriptEvent(&run, fixedNativeScriptEvidence{TaskID: task.ID, NodeID: node.ID}, head.now, "node."+status, message)
	run.Revision++
	run.UpdatedAt = laterTime(run.UpdatedAt, head.now)
	receipt.AppliedRevision = run.Revision
	return s.commitFamilyResult(ctx, head, run, receipt, raw, identity)
}

// pendingFamilyWorkspace relies on the frozen Runner workspace marker. Once
// a successful report establishes the family identity, a later result from
// a replacement workspace cannot advance the graph.
func (s runFamilyAuthority) pendingFamilyWorkspace(ctx context.Context, head runFamilyHead, task domain.RunnerTask) (string, error) {
	if task.Outputs == nil || task.Outputs.WorkspaceIdentity == "" {
		if task.Status == domain.RunnerTaskSuccess {
			return "", ErrFixedAdmissionCleanupRequired
		}
		return "", nil
	}
	identity := task.Outputs.WorkspaceIdentity
	if !domain.ValidRunnerWorkspaceIdentity(identity) {
		return "", ErrFixedAdmissionCleanupRequired
	}
	stored, err := s.payload(ctx, head.root, runFamilyWorkspaceKind, runFamilyWorkspaceKey)
	if errors.Is(err, gocql.ErrNotFound) {
		if task.Status == domain.RunnerTaskSuccess {
			return identity, nil
		}
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if string(stored) != identity {
		return "", ErrFixedAdmissionCleanupRequired
	}
	return "", nil
}

func (s runFamilyAuthority) commitFamilyResult(ctx context.Context, head runFamilyHead, run domain.Run,
	receipt runFamilyTaskReceipt, previous []byte, identity string,
) (bool, error) {
	graph, err := encodeRunGraphPayload(run, false, true)
	if err != nil {
		return false, err
	}
	body, err := json.Marshal(receipt)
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
	if identity != "" {
		s.insertPayload(batch, head.root, runFamilyWorkspaceKind, runFamilyWorkspaceKey, []byte(identity))
	}
	batch.Query("UPDATE "+s.table+" SET payload=? WHERE root_id=? AND kind=? AND entry_id=? IF payload=?",
		body, head.root, runFamilyTaskKind, receipt.TaskID, previous)
	applied, err := s.apply(batch)
	if err == nil {
		if !applied {
			return false, runstore.ErrRunDecisionStale
		}
		return true, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, _, readErr := s.readFamilyTask(proof, receipt.runFamilyTaskCandidate)
	if readErr == nil && observed == receipt {
		return true, nil
	}
	return false, errors.Join(ErrRunCommitUnknown, err, readErr)
}
