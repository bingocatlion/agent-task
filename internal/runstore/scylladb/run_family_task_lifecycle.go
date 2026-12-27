// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

// The task has a separate deadline in the same partition as the Worker
// lease. Every live mutation requires both deadlines at the ScyllaDB clock.
type runFamilyTaskAccess struct {
	Candidate runFamilyTaskCandidate
	Runner    string
	Claim     gocql.UUID
}

func (a runFamilyTaskAccess) valid() bool {
	return a.Claim != (gocql.UUID{}) && validRunnerID(a.Runner) && a.Runner == a.Candidate.Runner
}

func (r runFamilyTaskReceipt) validLifecycle() bool {
	if r.AppliedRevision < 0 || r.AppliedRevision > 0 && !terminalTaskStatus(r.Status) {
		return false
	}
	if r.Claim == (gocql.UUID{}) {
		return r.Status == "" && r.LeasedMS == 0 && r.ExpiresMS == 0 && r.StartedMS == 0 &&
			r.CompletedMS == 0 && r.Result == "" && r.RenewedFromMS == 0 && r.RenewalTTLMS == 0
	}
	if r.LeasedMS <= 0 || (r.RenewedFromMS == 0) != (r.RenewalTTLMS == 0) ||
		r.RenewedFromMS != 0 && r.RenewedFromMS <= r.LeasedMS || r.RenewalTTLMS < 0 {
		return false
	}
	switch r.Status {
	case domain.RunnerTaskLeased:
		return r.ExpiresMS > r.LeasedMS && r.StartedMS == 0 && r.CompletedMS == 0 && r.Result == ""
	case domain.RunnerTaskRunning:
		return r.ExpiresMS > r.LeasedMS && r.StartedMS >= r.LeasedMS && r.StartedMS < r.ExpiresMS &&
			r.CompletedMS == 0 && r.Result == ""
	default:
		started := r.StartedMS >= r.LeasedMS || r.StartedMS == 0 && r.Status != domain.RunnerTaskSuccess
		return terminalTaskStatus(r.Status) && r.ExpiresMS == 0 && started &&
			r.CompletedMS >= max(r.StartedMS, r.LeasedMS) && len(r.Result) <= taskSnapshotLimit && json.Valid([]byte(r.Result))
	}
}

func (r runFamilyTaskReceipt) taskSnapshot(task domain.RunnerTask) (domain.RunnerTask, error) {
	task.Attempt, task.Status = 1, r.Status
	task.LeaseUntil, task.StartedAt, task.CompletedAt = taskTime(r.ExpiresMS), taskTime(r.StartedMS), taskTime(r.CompletedMS)
	task.CreatedAt = time.UnixMilli(r.LeasedMS).UTC()
	task.UpdatedAt = time.UnixMilli(max(r.LeasedMS, r.StartedMS, r.CompletedMS)).UTC()
	if r.ExpiresMS != 0 {
		task.LeaseOwner = r.Runner
	}
	if r.Result != "" {
		var result scyllaTaskResult
		if err := json.Unmarshal([]byte(r.Result), &result); err != nil {
			return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
		}
		task.ExitCode, task.Result, task.Error = result.ExitCode, result.Result, result.Error
		task.Artifacts, task.Outputs = result.Artifacts, result.Outputs
	}
	return task, nil
}

func (s runFamilyAuthority) familyTaskScope(ctx context.Context, head runFamilyHead, candidate runFamilyTaskCandidate) (domain.RunnerTask, error) {
	if head.root != candidate.Root || head.project != candidate.Project || head.runner != candidate.Runner {
		return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
	}
	task, digest, err := s.familyScript(ctx, head, candidate.Node)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	if task.ID != candidate.TaskID || digest != candidate.Digest {
		return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
	}
	return task, nil
}

// mutateClaimedFamilyTask applies a lifecycle change under the existing
// claim and attempt. A no-op confirms the original lease without extending it.
func (s runFamilyAuthority) mutateClaimedFamilyTask(ctx context.Context, access runFamilyTaskAccess,
	cancellationReport bool,
	change func(runFamilyHead, domain.RunnerTask, runFamilyTaskReceipt) (runFamilyTaskReceipt, error),
) (domain.RunnerTask, error) {
	if !access.valid() {
		return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
	}
	candidate := access.Candidate
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, candidate.Root)
		if err != nil {
			return domain.RunnerTask{}, familyTaskError(err)
		}
		leaseErr := runFamilyLive(head, head.lease.Owner, candidate.Generation)
		if leaseErr != nil && !cancellationReport {
			return domain.RunnerTask{}, leaseErr
		}
		task, err := s.familyTaskScope(ctx, head, candidate)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		cancelProof := cancellationReport && task.DesiredState == domain.RunnerTaskDesiredCancel
		condition := liveLease
		if cancelProof {
			// The exact claim may report that its process has stopped after
			// expiry or Worker takeover. It cannot renew or restart work.
			if candidate.Generation > head.lease.Generation {
				return domain.RunnerTask{}, runnertaskstore.ErrLeaseLost
			}
			condition = noLeaseCondition
		} else if leaseErr != nil {
			return domain.RunnerTask{}, leaseErr
		}
		prior, raw, err := s.readFamilyTask(ctx, candidate)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if prior.runFamilyTaskCandidate != candidate || prior.Claim != access.Claim || terminalTaskStatus(prior.Status) ||
			!cancelProof && prior.ExpiresMS <= head.now.UnixMilli() {
			return domain.RunnerTask{}, runnertaskstore.ErrLeaseLost
		}
		next, err := change(head, task, prior)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if next == prior {
			current, err := s.readHead(ctx, candidate.Root)
			if err != nil {
				return domain.RunnerTask{}, err
			}
			if err := runFamilyLive(current, head.lease.Owner, candidate.Generation); err != nil {
				return domain.RunnerTask{}, err
			}
			if prior.ExpiresMS <= current.now.UnixMilli() {
				return domain.RunnerTask{}, runnertaskstore.ErrLeaseLost
			}
			if current.version == head.version {
				return prior.taskSnapshot(task)
			}
			continue
		}
		applied, err := s.writeFamilyTask(ctx, head, raw, next, condition)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if applied {
			return next.taskSnapshot(task)
		}
	}
	return domain.RunnerTask{}, ErrRunCommitUnknown
}

func (s runFamilyAuthority) startFamilyTask(ctx context.Context, access runFamilyTaskAccess) (domain.RunnerTask, error) {
	return s.mutateClaimedFamilyTask(ctx, access, false, func(head runFamilyHead, task domain.RunnerTask, receipt runFamilyTaskReceipt) (runFamilyTaskReceipt, error) {
		if task.DesiredState == domain.RunnerTaskDesiredCancel {
			return runFamilyTaskReceipt{}, runnertaskstore.ErrLeaseLost
		}
		if receipt.Status == domain.RunnerTaskLeased {
			receipt.Status, receipt.StartedMS = domain.RunnerTaskRunning, max(head.now.UnixMilli(), receipt.LeasedMS)
		}
		return receipt, nil
	})
}

// A retried heartbeat carries the previous deadline and the same TTL. An
// older heartbeat cannot extend the lease after a newer one has advanced it.
func (s runFamilyAuthority) renewFamilyTask(ctx context.Context, access runFamilyTaskAccess, previous time.Time, ttl time.Duration) (domain.RunnerTask, error) {
	if previous.IsZero() || ttl < time.Millisecond {
		return domain.RunnerTask{}, runnertaskstore.ErrLeaseLost
	}
	return s.mutateClaimedFamilyTask(ctx, access, false, func(head runFamilyHead, _ domain.RunnerTask, receipt runFamilyTaskReceipt) (runFamilyTaskReceipt, error) {
		if receipt.ExpiresMS != previous.UnixMilli() {
			if receipt.RenewedFromMS == previous.UnixMilli() && receipt.RenewalTTLMS == ttl.Milliseconds() {
				return receipt, nil
			}
			return runFamilyTaskReceipt{}, runnertaskstore.ErrLeaseLost
		}
		if next := head.now.Add(ttl).UnixMilli(); next > receipt.ExpiresMS {
			receipt.RenewedFromMS, receipt.RenewalTTLMS = receipt.ExpiresMS, ttl.Milliseconds()
			receipt.ExpiresMS = next
		}
		return receipt, nil
	})
}

// finishFamilyTask stores the Runner's exact terminal report. A duplicate
// acknowledges the receipt without granting permission to send more output.
func (s runFamilyAuthority) finishFamilyTask(ctx context.Context, access runFamilyTaskAccess, outcome domain.RunnerTask) error {
	candidate := access.Candidate
	if !access.valid() || !terminalTaskStatus(outcome.Status) ||
		outcome.ID != candidate.TaskID || outcome.RunnerID != access.Runner || outcome.RunID != candidate.Node.RunID ||
		outcome.NodeID != candidate.Node.NodeID || outcome.Attempt != 1 ||
		outcome.Status == domain.RunnerTaskSuccess && (outcome.ExitCode == nil || *outcome.ExitCode != 0 ||
			outcome.Outputs == nil || !domain.ValidRunnerWorkspaceIdentity(outcome.Outputs.WorkspaceIdentity)) {
		return runnertaskstore.ErrTaskConflict
	}
	payload, err := encodeRunnerTaskCompletion(outcome.ExitCode, outcome.Result, outcome.Error, outcome.Artifacts, outcome.Outputs)
	if err != nil {
		return err
	}
	matches := func() (bool, error) {
		prior, _, err := s.readFamilyTask(ctx, candidate)
		if err != nil {
			return false, err
		}
		if !terminalTaskStatus(prior.Status) {
			return false, nil
		}
		if prior.runFamilyTaskCandidate != candidate || prior.Claim != access.Claim ||
			prior.Status != outcome.Status || prior.Result != string(payload) {
			return false, runnertaskstore.ErrLeaseLost
		}
		return true, nil
	}
	if matched, err := matches(); matched || err != nil {
		return err
	}
	noWorkspace := outcome.Outputs != nil && outcome.Outputs.WorkspaceNotPrepared
	stopped := outcome.Outputs != nil && (outcome.Status == domain.RunnerTaskCanceled && noWorkspace ||
		outcome.Status != domain.RunnerTaskSuccess && domain.ValidRunnerWorkspaceIdentity(outcome.Outputs.WorkspaceIdentity))
	_, err = s.mutateClaimedFamilyTask(ctx, access, stopped, func(head runFamilyHead, _ domain.RunnerTask, receipt runFamilyTaskReceipt) (runFamilyTaskReceipt, error) {
		if noWorkspace && (outcome.Status != domain.RunnerTaskCanceled || receipt.StartedMS != 0 || outcome.Outputs.WorkspaceIdentity != "") {
			return runFamilyTaskReceipt{}, runnertaskstore.ErrTaskConflict
		}
		if receipt.Status != domain.RunnerTaskRunning && outcome.Status == domain.RunnerTaskSuccess {
			return runFamilyTaskReceipt{}, runnertaskstore.ErrLeaseLost
		}
		receipt.CompletedMS, receipt.ExpiresMS = max(head.now.UnixMilli(), receipt.StartedMS, receipt.LeasedMS), 0
		receipt.Status, receipt.Result = outcome.Status, string(payload)
		return receipt, nil
	})
	if err != nil {
		matched, readErr := matches()
		if matched {
			return nil
		}
		return errors.Join(err, readErr)
	}
	return nil
}

// readFamilyTaskResult allows a successor to recover an already committed
// report, provided the original node attempt is still attached and active.
func (s runFamilyAuthority) readFamilyTaskResult(ctx context.Context, root string, target runFamilyTaskNode, owner string, generation int) (domain.RunnerTask, bool, error) {
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, root)
		if err != nil {
			return domain.RunnerTask{}, false, familyTaskError(err)
		}
		if err := runFamilyLive(head, owner, generation); err != nil {
			return domain.RunnerTask{}, false, err
		}
		task, digest, err := s.familyScript(ctx, head, target)
		if err != nil {
			return domain.RunnerTask{}, false, err
		}
		candidate := runFamilyTaskCandidate{Root: root, Project: head.project, Runner: head.runner, Node: target,
			TaskID: task.ID, Digest: digest}
		receipt, _, err := s.readFamilyTask(ctx, candidate)
		if err != nil {
			return domain.RunnerTask{}, false, err
		}
		candidate.Generation = receipt.Generation
		if receipt.Generation > generation || receipt.runFamilyTaskCandidate != candidate || !terminalTaskStatus(receipt.Status) {
			return domain.RunnerTask{}, false, nil
		}
		stable, err := s.canReplay(ctx, head, owner, generation)
		if err != nil {
			return domain.RunnerTask{}, false, err
		}
		if stable {
			task, err = receipt.taskSnapshot(task)
			return task, err == nil, err
		}
	}
	return domain.RunnerTask{}, false, ErrRunCommitUnknown
}
