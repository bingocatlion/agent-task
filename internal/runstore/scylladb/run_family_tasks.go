// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	runFamilyTaskKind      = 4
	runFamilyReadyTaskKind = 6
)

type runFamilyTaskNode struct {
	RunID, NodeID string
	Attempt       int
}

type runFamilyTaskCandidate struct {
	Root, Project, Runner string
	Node                  runFamilyTaskNode
	TaskID, Digest        string
	Generation            int
}

type runFamilyTaskReceipt struct {
	runFamilyTaskCandidate
	Claim                                       gocql.UUID
	LeasedMS, ExpiresMS, StartedMS, CompletedMS int64
	RenewedFromMS, RenewalTTLMS                 int64
	AppliedRevision                             int
	Status, Result                              string
}

// familyScript derives the Runner input from the frozen graph. Queue
// candidates only carry its digest and coordinates.
func (s runFamilyAuthority) familyScript(ctx context.Context, head runFamilyHead, target runFamilyTaskNode) (domain.RunnerTask, string, error) {
	if !s.requireSource || head.version == math.MaxInt64 || target.Attempt < 1 || target.Attempt > math.MaxInt32 ||
		!validProjectID(target.RunID) || target.NodeID == "" || len(target.NodeID) > 191 {
		return domain.RunnerTask{}, "", runnertaskstore.ErrTaskConflict
	}
	sourceBody, err := s.payload(ctx, head.root, runFamilyHandoffKind, runFamilySourceKey)
	if err != nil {
		return domain.RunnerTask{}, "", familyTaskError(err)
	}
	var source runFamilyHandoffRecord
	if len(sourceBody) > runFamilyHandoffLimit || json.Unmarshal(sourceBody, &source) != nil || !source.valid() ||
		source.Handle.RunID != head.root || source.Slot.RunnerID != head.runner || source.Generation > head.lease.Generation {
		return domain.RunnerTask{}, "", runnertaskstore.ErrTaskConflict
	}
	branch, err := s.readFamilyLineage(ctx, head, target.RunID, true)
	if err != nil {
		return domain.RunnerTask{}, "", familyTaskError(err)
	}
	run := branch[0]
	state := run.Nodes[target.NodeID]
	if run.Status != "running" || run.ExecutionContext.ProjectID != head.project || run.ExecutionContext.ExecutionRunnerID != head.runner ||
		state == nil || state.Status != "running" || state.Attempt != target.Attempt || state.ChildRunID != "" {
		return domain.RunnerTask{}, "", runnertaskstore.ErrTaskConflict
	}
	task, digest, err := familyScriptSnapshot(run, head.root, head.runner, target)
	if err == nil && branch[len(branch)-1].CancelRequested {
		task.DesiredState = domain.RunnerTaskDesiredCancel
	}
	return task, digest, err
}

// familyScriptSnapshot derives the same input for a live offer and its
// archived history. The caller validates the appropriate lifecycle fence.
func familyScriptSnapshot(run domain.Run, root, runner string, target runFamilyTaskNode) (domain.RunnerTask, string, error) {
	index := slices.IndexFunc(run.WorkflowSnapshot.Nodes, func(node domain.WorkflowNode) bool { return node.ID == target.NodeID })
	if index < 0 {
		return domain.RunnerTask{}, "", runnertaskstore.ErrTaskConflict
	}
	node := run.WorkflowSnapshot.Nodes[index]
	if !validFixedNativeExecution(run) || !validFixedNativeNode(run, node) || !validFamilyShell(node) || len(run.RepositoryContexts()) != 0 {
		return domain.RunnerTask{}, "", ErrRunnerTaskUnsupported
	}
	sandbox, err := normalizeNativeTaskSandbox(run.WorkflowSnapshot.SandboxSnapshot)
	if err != nil {
		return domain.RunnerTask{}, "", err
	}
	paths, err := fixedNativeOutputPaths(node)
	if err != nil {
		return domain.RunnerTask{}, "", err
	}
	id, err := familyScriptTaskID(target)
	if err != nil {
		return domain.RunnerTask{}, "", err
	}
	task := domain.RunnerTask{
		ID: id, RunID: run.ID, NodeID: node.ID, RunnerID: runner, Provider: "terminal",
		Status: domain.RunnerTaskQueued, MaxAttempts: fixedNativeScriptAttempt,
		Command: node.Script, Workspace: "runs/" + root + "/workspace", Sandbox: sandbox,
		Invocation: &domain.RunnerInvocation{RunID: run.ID, NodeID: node.ID, InvocationID: id,
			ReportOutputs: true, ArtifactTransfer: true, OutputFiles: paths, RequireWorkspaceIdentity: true},
	}
	if run.ID != root {
		task.Invocation.WorkspaceRunID = root
	}
	body, err := encodeTaskSnapshot(scyllaTaskInput{
		Command: task.Command, Workspace: task.Workspace, Sandbox: sandbox, Invocation: task.Invocation,
	})
	if err != nil {
		return domain.RunnerTask{}, "", err
	}
	return task, artifactDigest(body), nil
}

func familyScriptTaskID(target runFamilyTaskNode) (string, error) {
	coordinates, err := json.Marshal(target)
	if err != nil {
		return "", err
	}
	return domain.RunnerFamilyScriptTaskPrefix + artifactDigest(coordinates), nil
}

func familyTaskError(err error) error {
	if errors.Is(err, gocql.ErrNotFound) || errors.Is(err, runstore.ErrRunChildConflict) {
		return runnertaskstore.ErrTaskConflict
	}
	return err
}

func (s runFamilyAuthority) readFamilyTask(ctx context.Context, candidate runFamilyTaskCandidate) (runFamilyTaskReceipt, []byte, error) {
	if !s.requireSource || s.table == "" {
		return runFamilyTaskReceipt{}, nil, runnertaskstore.ErrTaskConflict
	}
	var body []byte
	var deadline int64
	q := "SELECT payload,lease_until_ms FROM " + s.table + " WHERE root_id=? AND kind=? AND entry_id=?"
	err := s.session.Query(q, candidate.Root, runFamilyTaskKind, candidate.TaskID).
		WithContext(ctx).Consistency(gocql.LocalSerial).Scan(&body, &deadline)
	if errors.Is(err, gocql.ErrNotFound) {
		return runFamilyTaskReceipt{}, nil, nil
	}
	if err != nil {
		return runFamilyTaskReceipt{}, nil, err
	}
	receipt, err := decodeFamilyTaskRow(body, deadline, candidate.Root, candidate.TaskID)
	return receipt, body, err
}

func decodeFamilyTaskRow(body []byte, deadline int64, root, taskID string) (runFamilyTaskReceipt, error) {
	var receipt runFamilyTaskReceipt
	if len(body) > 2*taskSnapshotLimit+runFamilyHandoffLimit || json.Unmarshal(body, &receipt) != nil ||
		receipt.Generation < 1 || receipt.Root != root || receipt.TaskID != taskID ||
		receipt.ExpiresMS != deadline || !receipt.validLifecycle() {
		return runFamilyTaskReceipt{}, runnertaskstore.ErrTaskConflict
	}
	return receipt, nil
}

func (s runFamilyAuthority) writeFamilyTask(ctx context.Context, head runFamilyHead, previous []byte, receipt runFamilyTaskReceipt, condition leaseCondition) (bool, error) {
	body, err := json.Marshal(receipt)
	if err != nil {
		return false, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	batch := s.batch(ctx)
	if terminalTaskStatus(receipt.Status) && condition == noLeaseCondition {
		// A cancellation stop proof is bound to the original authenticated
		// claim and the cancelled family version, independent of Worker expiry.
		s.guardFamilyVersion(batch, head, op)
	} else {
		s.guard(batch, head, op)
	}
	if previous == nil {
		s.insertPayload(batch, head.root, runFamilyTaskKind, receipt.TaskID, body)
	} else {
		batch.Query("UPDATE "+s.table+" SET payload=?,lease_until_ms=? WHERE root_id=? AND kind=? AND entry_id=? IF payload=?"+string(condition),
			body, receipt.ExpiresMS, head.root, runFamilyTaskKind, receipt.TaskID, previous)
	}
	if receipt.Claim == (gocql.UUID{}) {
		candidate, err := json.Marshal(receipt.runFamilyTaskCandidate)
		if err != nil {
			return false, err
		}
		batch.Query("INSERT INTO "+s.table+" (root_id,kind,entry_id,payload) VALUES (?,?,?,?)",
			head.root, runFamilyReadyTaskKind, receipt.TaskID, candidate)
	} else if condition == noLeaseCondition && receipt.Status == domain.RunnerTaskLeased {
		batch.Query("DELETE FROM "+s.table+" WHERE root_id=? AND kind=? AND entry_id=?", head.root, runFamilyReadyTaskKind, receipt.TaskID)
	}
	applied, err := s.apply(batch)
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, _, readErr := s.readFamilyTask(proof, receipt.runFamilyTaskCandidate)
	if readErr == nil && observed == receipt {
		// Recheck authority before returning a recovered grant.
		return false, nil
	}
	return false, errors.Join(ErrRunCommitUnknown, err, readErr)
}

// stageFamilyTask keeps the same task ID after takeover. Only an unclaimed
// intent can be staged by a newer generation.
func (s runFamilyAuthority) stageFamilyTask(ctx context.Context, root string, target runFamilyTaskNode, owner string, generation int) (runFamilyTaskCandidate, error) {
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, root)
		if err != nil {
			return runFamilyTaskCandidate{}, familyTaskError(err)
		}
		if err := runFamilyLive(head, owner, generation); err != nil {
			return runFamilyTaskCandidate{}, err
		}
		task, digest, err := s.familyScript(ctx, head, target)
		if err != nil {
			return runFamilyTaskCandidate{}, err
		}
		if task.DesiredState == domain.RunnerTaskDesiredCancel {
			return runFamilyTaskCandidate{}, runstore.ErrRunDecisionStale
		}
		candidate := runFamilyTaskCandidate{Root: root, Project: head.project, Runner: head.runner, Node: target,
			TaskID: task.ID, Digest: digest, Generation: generation}
		prior, raw, err := s.readFamilyTask(ctx, candidate)
		if err != nil {
			return runFamilyTaskCandidate{}, err
		}
		if raw != nil {
			expected := candidate
			expected.Generation = prior.Generation
			if prior.runFamilyTaskCandidate != expected || prior.Generation > generation {
				return runFamilyTaskCandidate{}, runnertaskstore.ErrTaskConflict
			}
			if prior.Generation == generation {
				stable, err := s.canReplay(ctx, head, owner, generation)
				if stable || err != nil {
					return candidate, err
				}
				continue
			}
			if prior.Claim != (gocql.UUID{}) {
				return runFamilyTaskCandidate{}, runnertaskstore.ErrTaskConflict
			}
		}
		applied, err := s.writeFamilyTask(ctx, head, raw, runFamilyTaskReceipt{runFamilyTaskCandidate: candidate}, noLeaseCondition)
		if err != nil {
			return runFamilyTaskCandidate{}, err
		}
		if applied {
			return candidate, nil
		}
	}
	return runFamilyTaskCandidate{}, ErrRunCommitUnknown
}

// claimFamilyTask uses the authenticated Runner identity supplied by its caller.
// An exact claim can recover a live lease, but cannot extend it.
func (s runFamilyAuthority) claimFamilyTask(ctx context.Context, candidate runFamilyTaskCandidate, runner string, claim gocql.UUID, ttl time.Duration) (domain.RunnerTask, error) {
	access := runFamilyTaskAccess{Candidate: candidate, Runner: runner, Claim: claim}
	if !access.valid() || ttl < time.Millisecond {
		return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
	}
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, candidate.Root)
		if err != nil {
			return domain.RunnerTask{}, familyTaskError(err)
		}
		if err := runFamilyLive(head, head.lease.Owner, candidate.Generation); err != nil {
			return domain.RunnerTask{}, err
		}
		task, err := s.familyTaskScope(ctx, head, candidate)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if task.DesiredState == domain.RunnerTaskDesiredCancel {
			return domain.RunnerTask{}, runnertaskstore.ErrLeaseLost
		}
		prior, raw, err := s.readFamilyTask(ctx, candidate)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if prior.runFamilyTaskCandidate != candidate || prior.Claim != (gocql.UUID{}) && prior.Claim != claim {
			return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
		}
		if prior.Claim == claim {
			// Claim replay can only recover an undelivered start. A Runner
			// which already started the command must resume or report it.
			current, err := s.readHead(ctx, candidate.Root)
			if err != nil {
				return domain.RunnerTask{}, err
			}
			if err := runFamilyLive(current, head.lease.Owner, candidate.Generation); err != nil {
				return domain.RunnerTask{}, err
			}
			if prior.Status != domain.RunnerTaskLeased || prior.ExpiresMS <= current.now.UnixMilli() {
				return domain.RunnerTask{}, runnertaskstore.ErrLeaseLost
			}
			if current.version == head.version {
				return prior.taskSnapshot(task)
			}
			continue
		}
		prior.Claim, prior.Status = claim, domain.RunnerTaskLeased
		prior.LeasedMS, prior.ExpiresMS = head.now.UnixMilli(), head.now.Add(ttl).UnixMilli()
		applied, err := s.writeFamilyTask(ctx, head, raw, prior, noLeaseCondition)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if applied {
			return prior.taskSnapshot(task)
		}
	}
	return domain.RunnerTask{}, ErrRunCommitUnknown
}
