// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	runFamilyTaskKind   = 4
	runFamilyTaskPrefix = "rt-sc-family-script-"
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
	Claim gocql.UUID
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
	branch, err := s.lineage(ctx, head, target.RunID)
	if err != nil {
		return domain.RunnerTask{}, "", familyTaskError(err)
	}
	run := branch[0]
	index := slices.IndexFunc(run.WorkflowSnapshot.Nodes, func(node domain.WorkflowNode) bool { return node.ID == target.NodeID })
	state := run.Nodes[target.NodeID]
	if run.Status != "running" || run.ExecutionContext.ProjectID != head.project || run.ExecutionContext.ExecutionRunnerID != head.runner ||
		index < 0 || state == nil || state.Status != "running" || state.Attempt != target.Attempt || state.ChildRunID != "" {
		return domain.RunnerTask{}, "", runnertaskstore.ErrTaskConflict
	}
	node := run.WorkflowSnapshot.Nodes[index]
	if !validFixedNativeExecution(run) || !validFixedNativeNode(run, node) || node.Type != "script" || node.ScriptLanguage != "shell" ||
		strings.TrimSpace(node.Script) == "" || len(node.Script) > 128<<10 || node.Command != "" || node.AgentID != "" ||
		node.ExecutorID != "" || node.SOPWorkflowID != "" || len(run.RepositoryContexts()) != 0 {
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
	coordinates, err := json.Marshal(target)
	if err != nil {
		return domain.RunnerTask{}, "", err
	}
	id := runFamilyTaskPrefix + artifactDigest(coordinates)
	task := domain.RunnerTask{
		ID: id, RunID: run.ID, NodeID: node.ID, RunnerID: head.runner, Provider: "terminal",
		Status: domain.RunnerTaskQueued, MaxAttempts: fixedNativeScriptAttempt,
		Command: node.Script, Workspace: "runs/" + head.root + "/workspace", Sandbox: sandbox,
		Invocation: &domain.RunnerInvocation{RunID: run.ID, NodeID: node.ID, InvocationID: id,
			ReportOutputs: true, ArtifactTransfer: true, OutputFiles: paths, RequireWorkspaceIdentity: true},
	}
	body, err := encodeTaskSnapshot(scyllaTaskInput{
		Command: task.Command, Workspace: task.Workspace, Sandbox: sandbox, Invocation: task.Invocation,
	})
	if err != nil {
		return domain.RunnerTask{}, "", err
	}
	return task, artifactDigest(body), nil
}

func familyTaskError(err error) error {
	if errors.Is(err, gocql.ErrNotFound) || errors.Is(err, runstore.ErrRunChildConflict) {
		return runnertaskstore.ErrTaskConflict
	}
	return err
}

func (s runFamilyAuthority) readFamilyTask(ctx context.Context, candidate runFamilyTaskCandidate) (runFamilyTaskReceipt, []byte, error) {
	body, err := s.payload(ctx, candidate.Root, runFamilyTaskKind, candidate.TaskID)
	if errors.Is(err, gocql.ErrNotFound) {
		return runFamilyTaskReceipt{}, nil, nil
	}
	if err != nil {
		return runFamilyTaskReceipt{}, nil, err
	}
	var receipt runFamilyTaskReceipt
	if len(body) > runFamilyHandoffLimit || json.Unmarshal(body, &receipt) != nil || receipt.Generation < 1 ||
		receipt.Root != candidate.Root || receipt.TaskID != candidate.TaskID {
		return runFamilyTaskReceipt{}, nil, runnertaskstore.ErrTaskConflict
	}
	return receipt, body, nil
}

func (s runFamilyAuthority) writeFamilyTask(ctx context.Context, head runFamilyHead, previous []byte, receipt runFamilyTaskReceipt) (bool, error) {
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
	if previous == nil {
		s.insertPayload(batch, head.root, runFamilyTaskKind, receipt.TaskID, body)
	} else {
		batch.Query("UPDATE "+s.table+" SET payload=? WHERE root_id=? AND kind=? AND entry_id=? IF payload=?",
			body, head.root, runFamilyTaskKind, receipt.TaskID, previous)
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
		applied, err := s.writeFamilyTask(ctx, head, raw, runFamilyTaskReceipt{runFamilyTaskCandidate: candidate})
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
// An exact claim can be recovered, but a different claim cannot start the task.
func (s runFamilyAuthority) claimFamilyTask(ctx context.Context, candidate runFamilyTaskCandidate, runner string, claim gocql.UUID) (domain.RunnerTask, error) {
	if claim == (gocql.UUID{}) || !validRunnerID(runner) || runner != candidate.Runner {
		return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
	}
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, candidate.Root)
		if err != nil {
			return domain.RunnerTask{}, familyTaskError(err)
		}
		if head.project != candidate.Project || head.runner != runner {
			return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
		}
		if err := runFamilyLive(head, head.lease.Owner, candidate.Generation); err != nil {
			return domain.RunnerTask{}, err
		}
		task, digest, err := s.familyScript(ctx, head, candidate.Node)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if task.ID != candidate.TaskID || digest != candidate.Digest {
			return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
		}
		prior, raw, err := s.readFamilyTask(ctx, candidate)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if prior.runFamilyTaskCandidate != candidate || prior.Claim != (gocql.UUID{}) && prior.Claim != claim {
			return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
		}
		if prior.Claim == claim {
			stable, err := s.canReplay(ctx, head, head.lease.Owner, candidate.Generation)
			if stable || err != nil {
				if err != nil {
					return domain.RunnerTask{}, err
				}
				return task, nil
			}
			continue
		}
		prior.Claim = claim
		applied, err := s.writeFamilyTask(ctx, head, raw, prior)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if applied {
			return task, nil
		}
	}
	return domain.RunnerTask{}, ErrRunCommitUnknown
}
