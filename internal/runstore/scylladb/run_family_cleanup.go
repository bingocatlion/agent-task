// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	runFamilyCleanupKind = 7
	runFamilyCleanupKey  = "cleanup"
)

type runFamilyCleanup struct {
	Held        FixedAdmissionTicket       `json:"held"`
	RunRevision int                        `json:"runRevision"`
	Identity    string                     `json:"identity,omitempty"`
	Generation  int                        `json:"generation"`
	PreparedMS  int64                      `json:"preparedMs"`
	Receipt     *fixedNativeCleanupReceipt `json:"receipt,omitempty"`
	Released    *FixedAdmissionTicket      `json:"released,omitempty"`
}

func (e runFamilyCleanup) task() domain.RunnerTask {
	id := nativeCleanupTaskID(e.Held, "run-family")
	return boundNativeCleanupTask(e.Held, id, e.Identity, e.Generation, e.PreparedMS)
}

func (e runFamilyCleanup) releaseOperation() gocql.UUID {
	if e.Identity == "" {
		return admissionOperation(e.Held.RunID, e.Held.Epoch, "family-no-workspace/"+e.Held.OperationID.String())
	}
	return admissionOperation(e.Held.RunID, e.Held.Epoch, "family-workspace-release/"+e.task().ID+"/"+e.Receipt.TaskOperation.String())
}

func (e runFamilyCleanup) canRelease() bool {
	return e.Identity == "" || e.Receipt != nil
}

func (e runFamilyCleanup) authorizes(ticket FixedAdmissionTicket) bool {
	return e.canRelease() && verifyRunTicket(ticket, FixedAdmissionReleased) &&
		relatedRunTicket(e.Held, ticket, 1) && ticket.OperationID == e.releaseOperation()
}

func (r *RunsRepo) readFamilyCleanup(ctx context.Context, runID string) (runFamilyHead, domain.Run, *runFamilyCleanup, error) {
	source, handoff, err := r.readRunFamilyHandoff(ctx, runID)
	if err != nil {
		return runFamilyHead{}, domain.Run{}, nil, err
	}
	for range workerClaimCASAttempts {
		head, err := r.families.readHead(ctx, runID)
		if err != nil {
			return head, domain.Run{}, nil, err
		}
		run, err := r.families.readGraph(ctx, head, runID)
		if err != nil {
			return head, run, nil, err
		}
		if !validFamilyRoot(run) || head.runner != handoff.Slot.RunnerID || head.project != source.project {
			return head, run, nil, ErrRunFamilyHandoffConflict
		}
		body, err := r.families.payload(ctx, head.root, runFamilyCleanupKind, runFamilyCleanupKey)
		if errors.Is(err, gocql.ErrNotFound) {
			return head, run, nil, nil
		}
		if err != nil {
			return head, run, nil, err
		}
		// The release acknowledgement and graph change in the same CAS.
		// A serial read of either row can still straddle that CAS with a
		// subsequent read of the other row. Validate only one version.
		current, err := r.families.readHead(ctx, runID)
		if err != nil {
			return head, run, nil, err
		}
		if current.version != head.version {
			continue
		}
		cleanup, err := decodeFamilyCleanup(head, run, handoff.Slot, body)
		return head, run, cleanup, err
	}
	return runFamilyHead{}, domain.Run{}, nil, ErrRunCommitUnknown
}

func decodeFamilyCleanup(head runFamilyHead, run domain.Run, ticket FixedAdmissionTicket, body []byte) (*runFamilyCleanup, error) {
	var cleanup runFamilyCleanup
	if len(body) > 4096 || json.Unmarshal(body, &cleanup) != nil || cleanup.Held != ticket ||
		cleanup.RunRevision <= 0 || cleanup.Generation <= 0 || cleanup.Generation > head.lease.Generation ||
		cleanup.PreparedMS <= 0 || !domain.TerminalRunStatus(run.Status) || run.HasActiveNode() ||
		cleanup.Identity != "" && !domain.ValidRunnerWorkspaceIdentity(cleanup.Identity) {
		return nil, ErrFixedAdmissionCleanupRequired
	}
	if receipt := cleanup.Receipt; receipt != nil {
		if cleanup.Identity == "" || receipt.TaskVersion <= 0 || receipt.TaskOperation == (gocql.UUID{}) ||
			receipt.CompletedMS <= 0 || !domain.ValidRunnerWorkspaceIdentity(receipt.WorkspaceCleanupWitness) ||
			receipt.ReleaseOperation != cleanup.releaseOperation() {
			return nil, ErrFixedAdmissionCleanupRequired
		}
	}
	if cleanup.Released == nil {
		if run.Revision != cleanup.RunRevision || run.AdmissionState != FixedAdmissionHeld || !run.WorkspaceCleanedAt.IsZero() {
			return nil, ErrFixedAdmissionCleanupRequired
		}
	} else if !cleanup.authorizes(*cleanup.Released) || run.Revision <= cleanup.RunRevision ||
		run.AdmissionState != FixedAdmissionReleased ||
		cleanup.Receipt != nil && run.WorkspaceCleanedAt.UnixMilli() != cleanup.Receipt.CompletedMS ||
		cleanup.Receipt == nil && !run.WorkspaceCleanedAt.IsZero() {
		return nil, ErrFixedAdmissionCleanupRequired
	}
	return &cleanup, nil
}

// familyCleanupWorkspace checks the full root partition, including old task
// attempts. An expired but started shell is never proof that its work stopped.
func (s runFamilyAuthority) familyCleanupWorkspace(ctx context.Context, head runFamilyHead) (string, error) {
	stmt := "SELECT payload FROM " + s.table + " WHERE root_id=? AND kind=?"
	graphs := s.session.Query(stmt, head.root, runFamilyGraphKind).WithContext(ctx).Consistency(gocql.LocalSerial).Iter()
	var body []byte
	for graphs.Scan(&body) {
		var run domain.Run
		if decodeRunGraph(body, &run) != nil || !domain.TerminalRunStatus(run.Status) || run.HasActiveNode() {
			return "", errors.Join(ErrFixedAdmissionCleanupRequired, graphs.Close())
		}
	}
	if err := graphs.Close(); err != nil {
		return "", err
	}
	stmt = "SELECT entry_id,payload,lease_until_ms FROM " + s.table + " WHERE root_id=? AND kind=?"
	tasks := s.session.Query(stmt, head.root, runFamilyTaskKind).WithContext(ctx).Consistency(gocql.LocalSerial).Iter()
	var id string
	var deadline int64
	var workspacePossible, conflictingIdentity bool
	var receiptIdentity string
	for tasks.Scan(&id, &body, &deadline) {
		receipt, err := decodeFamilyTaskRow(body, deadline, head.root, id)
		if err != nil || receipt.Runner != head.runner || receipt.Project != head.project ||
			receipt.Generation > head.lease.Generation || deadline > head.now.UnixMilli() ||
			receipt.StartedMS > 0 && (!terminalTaskStatus(receipt.Status) || receipt.AppliedRevision <= 0) {
			return "", errors.Join(ErrFixedAdmissionCleanupRequired, err, tasks.Close())
		}
		if receipt.Claim != (gocql.UUID{}) {
			var result scyllaTaskResult
			hasOutputs := receipt.Result != "" && json.Unmarshal([]byte(receipt.Result), &result) == nil && result.Outputs != nil
			neverPrepared := hasOutputs && receipt.Status == domain.RunnerTaskCanceled && receipt.StartedMS == 0 &&
				result.Outputs.WorkspaceNotPrepared && result.Outputs.WorkspaceIdentity == ""
			workspacePossible = workspacePossible || !neverPrepared
			if hasOutputs && receipt.AppliedRevision > 0 && domain.ValidRunnerWorkspaceIdentity(result.Outputs.WorkspaceIdentity) {
				observed := result.Outputs.WorkspaceIdentity
				conflictingIdentity = conflictingIdentity || receiptIdentity != "" && receiptIdentity != observed
				receiptIdentity = observed
			}
		}
	}
	if err := tasks.Close(); err != nil {
		return "", err
	}
	identity, err := s.payload(ctx, head.root, runFamilyWorkspaceKind, runFamilyWorkspaceKey)
	if errors.Is(err, gocql.ErrNotFound) {
		if !workspacePossible {
			return "", nil
		}
		// Older Workers did not bind failed scripts. Recover only a unique
		// workspace from receipts already consumed by the family graph.
		if receiptIdentity != "" && !conflictingIdentity {
			return receiptIdentity, nil
		}
	}
	if err != nil || !domain.ValidRunnerWorkspaceIdentity(string(identity)) {
		return "", errors.Join(ErrFixedAdmissionCleanupRequired, err)
	}
	return string(identity), nil
}

func (s runFamilyAuthority) writeFamilyCleanup(ctx context.Context, head runFamilyHead, cleanup runFamilyCleanup, run *domain.Run) (bool, error) {
	if head.version == math.MaxInt64 {
		return false, ErrFixedAdmissionCleanupRequired
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	body, err := json.Marshal(cleanup)
	if err != nil {
		return false, err
	}
	batch := s.batch(ctx)
	s.guardFamilyVersion(batch, head, op)
	batch.Query("INSERT INTO "+s.table+" (root_id,kind,entry_id,payload) VALUES (?,?,?,?)", head.root, runFamilyCleanupKind, runFamilyCleanupKey, body)
	if run != nil {
		payload, err := encodeRunGraphPayload(*run, false, true)
		if err != nil {
			return false, err
		}
		s.updateGraph(batch, head.root, run.ID, payload)
	}
	applied, err := s.apply(batch)
	if err != nil {
		return false, errors.Join(ErrRunCommitUnknown, err)
	}
	return applied, nil
}

func (c *FixedAdmissionCoordinator) reconcileFamilyCleanup(ctx context.Context, ticket FixedAdmissionTicket, tasks *RunnerTasksRepo) error {
	if err := c.runs.validateNativeCleanupTasks(tasks); err != nil {
		return err
	}
	for range workerClaimCASAttempts {
		head, run, cleanup, err := c.runs.readFamilyCleanup(ctx, ticket.RunID)
		if err != nil {
			return err
		}
		if !domain.TerminalRunStatus(run.Status) || run.HasActiveNode() {
			return ErrFixedAdmissionCleanupRequired
		}
		if cleanup == nil {
			if run.AdmissionState != FixedAdmissionHeld || !run.WorkspaceCleanedAt.IsZero() {
				return ErrFixedAdmissionCleanupRequired
			}
			identity, err := c.runs.families.familyCleanupWorkspace(ctx, head)
			if err != nil {
				return err
			}
			intent := runFamilyCleanup{Held: ticket, Identity: identity, Generation: head.lease.Generation,
				RunRevision: run.Revision, PreparedMS: head.now.UnixMilli()}
			if _, err := c.runs.families.writeFamilyCleanup(ctx, head, intent, nil); err != nil {
				return err
			}
			continue
		}
		if cleanup.Held != ticket {
			return ErrFixedAdmissionCleanupRequired
		}
		if !cleanup.canRelease() {
			task := cleanup.task()
			if err := tasks.PutRunnerTask(task); err != nil {
				return err
			}
			proof, err := tasks.workspaceCleanupTaskReceipt(ctx, task)
			if err != nil {
				return err
			}
			cleanup.Receipt = &proof
			proof.ReleaseOperation = cleanup.releaseOperation()
			if _, err := c.runs.families.writeFamilyCleanup(ctx, head, *cleanup, nil); err != nil {
				return err
			}
			continue
		}
		released, err := c.queue.Release(ctx, ticket, cleanup.releaseOperation())
		if err != nil {
			return err
		}
		_, _, err = c.applyFixedAdmissionTicket(ctx, released)
		return err
	}
	return ErrRunCommitUnknown
}

func (c *FixedAdmissionCoordinator) settleFamilyCleanupRelease(ctx context.Context, ticket FixedAdmissionTicket) (domain.Run, error) {
	for range workerClaimCASAttempts {
		head, run, cleanup, err := c.runs.readFamilyCleanup(ctx, ticket.RunID)
		if err != nil {
			return domain.Run{}, err
		}
		if cleanup == nil || !cleanup.authorizes(ticket) || run.Revision == math.MaxInt {
			return domain.Run{}, ErrFixedAdmissionCleanupRequired
		}
		if cleanup.Released != nil {
			if *cleanup.Released != ticket {
				return domain.Run{}, ErrFixedAdmissionCleanupRequired
			}
			return run, nil
		}
		cleanup.Released = &ticket
		run.AdmissionState = FixedAdmissionReleased
		message := "未使用原 Runner 工作区，已释放运行名额"
		if cleanup.Receipt != nil {
			run.WorkspaceCleanedAt = time.UnixMilli(cleanup.Receipt.CompletedMS).UTC()
			message = "原 Runner 已清理工作区并释放运行名额"
		}
		run.Revision++
		run.UpdatedAt = laterTime(run.UpdatedAt, head.now)
		run.Events = append(run.Events, domain.RunEvent{ID: "run.admission_released:" + ticket.OperationID.String(), RunID: run.ID,
			Type: "run.admission_released", Message: message, Timestamp: run.UpdatedAt})
		applied, err := c.runs.families.writeFamilyCleanup(ctx, head, *cleanup, &run)
		if applied || err != nil {
			return run, err
		}
	}
	return domain.Run{}, ErrRunCommitUnknown
}

// FamilyDispatchSettled compares a fresh graph and release acknowledgement
// with the original Runner ticket before a Hub callback is eligible.
func (c *FixedAdmissionCoordinator) FamilyDispatchSettled(ctx context.Context, run domain.Run) (bool, error) {
	_, current, cleanup, err := c.runs.readFamilyCleanup(ctx, run.ID)
	if err != nil || cleanup == nil || cleanup.Released == nil ||
		current.ExecutionContext.ProjectID != run.ExecutionContext.ProjectID || current.Status != run.Status {
		return false, err
	}
	ticket, found, err := c.queue.ReadTicket(ctx, cleanup.Held.RunnerID, cleanup.Held.RunID)
	return found && ticket == *cleanup.Released && err == nil, err
}

func (r *RunnerTasksRepo) authorizeFamilyRunnerCleanup(ctx context.Context, task domain.RunnerTask) error {
	_, _, cleanup, err := r.family.runs.readFamilyCleanup(ctx, task.RunID)
	if err != nil {
		return err
	}
	if cleanup == nil || cleanup.canRelease() {
		return errCleanupTaskNotEligible
	}
	expected := cleanup.task()
	if task.ID != expected.ID || task.RunnerID != expected.RunnerID || task.ExpectedWorkspaceIdentity != expected.ExpectedWorkspaceIdentity ||
		task.WorkspaceCleanupGeneration != expected.WorkspaceCleanupGeneration || task.MaxAttempts != expected.MaxAttempts {
		return errCleanupTaskNotEligible
	}
	actual, found, err := r.family.admission.ReadTicket(ctx, cleanup.Held.RunnerID, cleanup.Held.RunID)
	if err != nil {
		return err
	}
	if !found || actual != cleanup.Held {
		return errCleanupTaskNotEligible
	}
	return r.authorizeWorkspaceRunner(ctx, task.RunnerID, true)
}
