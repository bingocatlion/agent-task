// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

type leaseCondition string

const (
	noLeaseCondition leaseCondition = ""
	liveLease        leaseCondition = ` AND lease_until_ms > toUnixTimestamp(now())`
	expiredLease     leaseCondition = ` AND lease_until_ms <= toUnixTimestamp(now())`
)

type runMutation struct {
	run               domain.Run
	state             string
	condition         leaseCondition
	expectedOperation gocql.UUID
	unchanged         bool
	fixedAdmission    *fixedRunAdmissionEvidence
	workerClaim       *workerClaimEvidence
}

func validRunStatus(status string) bool {
	return status == "queued" || status == "running" || status == "waiting" || domain.TerminalRunStatus(status)
}

func activeRunStatus(status string) bool { return status == "running" || status == "waiting" }

func initialRun(id, project string, run domain.Run) (domain.Run, error) {
	return initialRunForAdmission(id, project, run, false)
}

func initialRunForAdmission(id, project string, run domain.Run, auto bool) (domain.Run, error) {
	if run.ID != "" && run.ID != id {
		return domain.Run{}, runstore.ErrRunIDAlreadyDispatched
	}
	ec := run.ExecutionContext
	if run.Kind != "" || run.WorkflowID == "" || run.WorkflowID != run.WorkflowSnapshot.ID ||
		ec.ProjectID != project || ec.ResponsibleUserID <= 0 || ec.ParentRunID != "" || ec.ParentNodeID != "" || ec.WorkspaceRunID != "" ||
		(!auto && (!ec.ExecutionPinned || ec.ExecutionRunnerID == "" || ec.ExecutionMode != domain.ExecutionModeRunner || ec.ExecutionPool == domain.ExecutionPoolProjectAuto) ||
			auto && !unplacedProjectAutoRun(run)) ||
		ec.RunID != "" && ec.RunID != id || run.Status != "running" && run.Status != "queued" ||
		run.OwnerInstanceID != "" || run.Generation != 0 || !run.LeaseUntil.IsZero() || run.CancelRequested || run.PauseRequested ||
		run.AdmissionState != "" || run.ConcurrencyExempt {
		return domain.Run{}, runstore.ErrRunDispatchRequired
	}
	for _, node := range run.Nodes {
		if node == nil || node.Status != "pending" || node.Attempt != 0 || node.ChildRunID != "" {
			return domain.Run{}, ErrRunGraphUnsupported
		}
	}
	run.ID, run.ExecutionContext.RunID = id, id
	if run.ExecutionContext.TraceID == "" {
		run.ExecutionContext.TraceID = id
	}
	run.Revision = 1
	now := time.Now().UTC()
	run.CreatedAt, run.UpdatedAt = now, now
	run.Events = slices.Clone(run.Events)
	for i := range run.Events {
		if run.Events[i].RunID == "" {
			run.Events[i].RunID = id
		}
	}
	if run.Status == "queued" {
		run.QueueEnteredAt = run.CreatedAt
	}
	return run, nil
}

func encodeRunGraph(run domain.Run) ([]byte, error) {
	return encodeRunGraphProjection(run, false)
}

func encodeRunGraphProjection(run domain.Run, historical bool) ([]byte, error) {
	return encodeRunGraphPayload(run, historical, false)
}

func encodeRunGraphPayload(run domain.Run, historical, family bool) ([]byte, error) {
	if len(run.Logs) != 0 || len(run.Telemetry) != 0 || !historical && (run.LogSequence != 0 || run.TelemetrySequence != 0) ||
		len(run.WorkflowSnapshot.Nodes) != len(run.Nodes) {
		return nil, ErrRunGraphUnsupported
	}
	nodes := make(map[string]bool, len(run.Nodes))
	for _, definition := range run.WorkflowSnapshot.Nodes {
		node := run.Nodes[definition.ID]
		if definition.ID == "" || nodes[definition.ID] || node == nil || node.NodeID != definition.ID {
			return nil, ErrRunGraphUnsupported
		}
		if node.ChildRunID != "" && (!family || definition.Type != "sop" || node.Attempt <= 0 ||
			node.ChildRunID != runstore.NativeRunnerChildRunID(run.ID, definition.ID, node.Attempt)) {
			return nil, ErrRunGraphUnsupported
		}
		nodes[definition.ID] = true
	}
	events := make(map[string]bool, len(run.Events))
	for _, event := range run.Events {
		if event.ID == "" || events[event.ID] || event.RunID != run.ID {
			return nil, ErrRunGraphUnsupported
		}
		events[event.ID] = true
	}
	artifacts := make(map[string]bool, len(run.Artifacts))
	var blobIDs map[string]string
	for _, artifact := range run.Artifacts {
		if artifact.ID == "" || artifacts[artifact.ID] || artifact.RunID != run.ID || artifact.Content != "" || artifact.Size < 0 {
			return nil, ErrRunGraphUnsupported
		}
		artifacts[artifact.ID] = true
		if artifact.BlobID != "" {
			if len(artifact.BlobID) > 191 {
				return nil, ErrRunGraphUnsupported
			}
			if blobIDs == nil {
				blobIDs = make(map[string]string)
			}
			blobIDs[artifact.ID] = artifact.BlobID
		}
	}
	run.OwnerInstanceID, run.Generation, run.LeaseUntil = "", 0, time.Time{}
	payload, err := json.Marshal(struct {
		domain.Run
		BlobIDs map[string]string `json:"artifactBlobIDs,omitempty"`
	}{Run: run, BlobIDs: blobIDs})
	if err != nil {
		return nil, err
	}
	if len(payload) > maxRunGraphBytes {
		return nil, ErrRunGraphUnsupported
	}
	return payload, nil
}

func decodeRunGraph(payload []byte, run *domain.Run) error {
	if err := json.Unmarshal(payload, run); err != nil {
		return err
	}
	if len(run.Artifacts) == 0 {
		return nil
	}
	var stored struct {
		BlobIDs map[string]string `json:"artifactBlobIDs"`
	}
	if err := json.Unmarshal(payload, &stored); err != nil {
		return err
	}
	for i := range run.Artifacts {
		entry := &run.Artifacts[i]
		entry.BlobID = stored.BlobIDs[entry.ID]
		delete(stored.BlobIDs, entry.ID)
	}
	if len(stored.BlobIDs) != 0 {
		return ErrRunGraphUnsupported
	}
	return nil
}

func (r *RunsRepo) mutateRun(runID string, leaseOnly bool, plan func(runCommand) (runMutation, error)) (domain.Run, error) {
	return r.mutateRunContext(context.Background(), runID, leaseOnly, plan)
}

func (r *RunsRepo) mutateRunContext(ctx context.Context, runID string, leaseOnly bool, plan func(runCommand) (runMutation, error)) (domain.Run, error) {
	return r.mutateRunContextWithFirstRead(ctx, runID, leaseOnly, plan, nil)
}

func (r *RunsRepo) mutateRunContextWithFirstRead(ctx context.Context, runID string, leaseOnly bool, plan func(runCommand) (runMutation, error),
	firstRead func(context.Context) (runCommand, bool),
) (domain.Run, error) {
	address, err := commandAddress(runID)
	if err != nil {
		return domain.Run{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if firstRead != nil && !leaseOnly {
		if current, ok := firstRead(ctx); ok && current.address == address && current.mySQLOrigin == nil &&
			current.state == commandActive && current.operation != (gocql.UUID{}) {
			mutation, err := plan(current)
			if err == nil && !mutation.unchanged {
				mutation.expectedOperation = current.operation
				run, final, err := r.tryRunMutation(ctx, current, leaseOnly, mutation)
				if final {
					return run, err
				}
			}
		}
		// A failed observation, local plan or definitively rejected CAS
		// uses the original serial lookup and retry budget.
	}
	for range 4 {
		current, err := r.readCommandView(ctx, address, !leaseOnly)
		if err != nil {
			return domain.Run{}, err
		}
		if current.mySQLOrigin != nil {
			return domain.Run{}, runstore.ErrRunDispatchNotFound
		}
		if _, err := current.visibleRun(); err != nil {
			return domain.Run{}, err
		}
		mutation, err := plan(current)
		if err != nil || mutation.unchanged {
			return mutation.run, err
		}
		run, final, err := r.tryRunMutation(ctx, current, leaseOnly, mutation)
		if final || err != nil {
			return run, err
		}
		// This attempt certainly did not apply. Read again and only proceed
		// if the original revision/control/lease expectations still hold.
	}
	return domain.Run{}, runstore.ErrRunDecisionStale
}

// A final result is either a committed mutation or an unknown CAS outcome.
// Both stop retries. Local preparation errors and CAS rejections did not write.
func (r *RunsRepo) tryRunMutation(ctx context.Context, current runCommand, leaseOnly bool, mutation runMutation) (domain.Run, bool, error) {
	if current.version == math.MaxInt64 {
		return domain.Run{}, false, errors.New("ScyllaDB run command version exhausted")
	}
	var payload, header, admission []byte
	var err error
	if !leaseOnly {
		payload, err = encodeRunGraph(mutation.run)
		if err != nil {
			return domain.Run{}, false, err
		}
		if r.runIndexEnabled() {
			header, err = encodeRunHeader(mutation.run)
			if err != nil {
				return domain.Run{}, false, err
			}
		}
	}
	if mutation.fixedAdmission != nil {
		if leaseOnly || !r.fixedAdmission {
			return domain.Run{}, false, ErrFixedRunAdmissionConflict
		}
		admission, err = encodeFixedRunAdmission(mutation.fixedAdmission)
		if err != nil {
			return domain.Run{}, false, err
		}
	}
	if mutation.workerClaim != nil && (leaseOnly || !r.workerClaims) {
		return domain.Run{}, false, ErrFixedWorkerClaimConflict
	}
	operation, err := gocql.RandomUUID()
	if err != nil {
		return domain.Run{}, false, err
	}
	next := current
	next.run, next.version, next.operation = mutation.run, current.version+1, operation
	if mutation.state != "" {
		next.state = mutation.state
	}
	applied, err := r.applyRunMutation(ctx, next, current.version, payload, header, admission, leaseOnly, mutation)
	if err != nil {
		if recovered := r.confirmOperation(ctx, next, err); recovered != nil {
			return domain.Run{}, true, recovered
		}
		applied = true
	}
	if applied {
		return next.run, true, nil
	}
	return domain.Run{}, false, nil
}

func (r *RunsRepo) applyRunMutation(ctx context.Context, next runCommand, version int64,
	payload, header, admission []byte, leaseOnly bool, mutation runMutation,
) (bool, error) {
	where := ` WHERE command_id = ? IF command_version = ?` + string(mutation.condition)
	if leaseOnly {
		query := `UPDATE ` + r.table + ` SET command_version = ?, operation_id = ?, lease_owner = ?, lease_generation = ?, lease_until_ms = ?` + where
		return r.cas(ctx, query, next.version, next.operation, next.run.OwnerInstanceID, int64(next.run.Generation), deadlineMillis(next.run.LeaseUntil),
			next.address, version)
	}
	fields := `command_state = ?, command_version = ?, operation_id = ?, run_status = ?, run_payload = ?`
	args := []any{next.state, next.version, next.operation, next.run.Status, payload}
	if header != nil {
		fields += `, run_header = ?`
		args = append(args, header)
	}
	if admission != nil {
		fields += `, fixed_admission = ?`
		args = append(args, admission)
	}
	if mutation.workerClaim != nil {
		payload, err := encodeWorkerClaimEvidence(mutation.workerClaim)
		if err != nil {
			return false, err
		}
		fields += `, worker_claim = ?, worker_claim_until_ms = ?`
		args = append(args, payload, mutation.workerClaim.DeadlineMS)
	}
	args = append(args, next.address, version)
	if mutation.expectedOperation != (gocql.UUID{}) {
		where += " AND operation_id = ? AND command_state = ?"
		args = append(args, mutation.expectedOperation, commandActive)
	}
	return r.cas(ctx, `UPDATE `+r.table+` SET `+fields+where, args...)
}

func runLease(run domain.Run) runstore.Lease {
	return runstore.Lease{Owner: run.OwnerInstanceID, Generation: run.Generation, Until: run.LeaseUntil}
}

func assignLease(run *domain.Run, lease runstore.Lease) {
	run.OwnerInstanceID, run.Generation, run.LeaseUntil = lease.Owner, lease.Generation, lease.Until
}

func (r *RunsRepo) TryAcquireRunLease(id, instanceID string, generation int, ttl time.Duration) error {
	if ttl <= 0 || strings.TrimSpace(instanceID) == "" {
		return runstore.ErrRunLeaseLost
	}
	_, err := r.mutateRun(id, true, func(current runCommand) (runMutation, error) {
		run := current.run
		if current.fixedAdmission != nil || !activeRunStatus(run.Status) {
			return runMutation{}, runstore.ErrRunCannotBeLeased
		}
		previous := runLease(run)
		next, err := previous.Acquire(run.Status, instanceID, generation, current.serverNow, max(ttl, time.Millisecond))
		if err != nil {
			return runMutation{}, err
		}
		next.Until = next.Until.Truncate(time.Millisecond)
		assignLease(&run, next)
		condition := noLeaseCondition
		if previous.Owner != "" {
			condition = expiredLease
			if previous.Until.After(current.serverNow) {
				condition = liveLease
			}
		}
		return runMutation{run: run, condition: condition}, nil
	})
	return err
}

func (r *RunsRepo) RenewRunLease(id, instanceID string, generation int, ttl time.Duration) error {
	if ttl <= 0 || strings.TrimSpace(instanceID) == "" {
		return runstore.ErrRunLeaseLost
	}
	_, err := r.mutateRun(id, true, func(current runCommand) (runMutation, error) {
		run := current.run
		if current.fixedAdmission != nil || !activeRunStatus(run.Status) || !runLease(run).HeldBy(instanceID, generation, current.serverNow) {
			return runMutation{}, runstore.ErrRunLeaseLost
		}
		run.LeaseUntil = current.serverNow.Add(max(ttl, time.Millisecond)).Truncate(time.Millisecond)
		return runMutation{run: run, condition: liveLease}, nil
	})
	return err
}

func (r *RunsRepo) ReleaseRunLease(id, instanceID string, generation int) error {
	_, err := r.mutateRun(id, true, func(current runCommand) (runMutation, error) {
		run := current.run
		if current.fixedAdmission != nil || instanceID == "" || run.OwnerInstanceID != instanceID || run.Generation != generation {
			return runMutation{}, runstore.ErrRunLeaseLost
		}
		run.OwnerInstanceID, run.LeaseUntil = "", time.Time{}
		return runMutation{run: run}, nil
	})
	return err
}

func (r *RunsRepo) PutRun(run domain.Run) error {
	return r.writeRunGraph(run, run.Revision, false)
}

func (r *RunsRepo) PutRunAtRevision(run domain.Run, revision int) error {
	return r.writeRunGraph(run, revision, true)
}

func (r *RunsRepo) writeRunGraph(proposed domain.Run, revision int, decision bool) error {
	_, err := r.mutateRun(proposed.ID, false, func(current runCommand) (runMutation, error) {
		if current.fixedAdmission != nil {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		run := current.run
		if domain.TerminalRunStatus(run.Status) {
			return runMutation{}, runstore.ErrRunDispatchClosed
		}
		if !activeRunStatus(run.Status) || !validRunStatus(proposed.Status) || proposed.Status == "queued" ||
			revision != run.Revision || proposed.Revision != revision || !sameRunGraphIdentity(run, proposed) ||
			!preservesRunEvidence(run, proposed) {
			return runMutation{}, runstore.ErrRunDecisionStale
		}
		if run.CancelRequested && (decision || proposed.Status != "cancelled") {
			return runMutation{}, runstore.ErrRunCancelPending
		}
		if proposed.Generation != run.Generation {
			return runMutation{}, runstore.ErrRunLeaseLost
		}
		condition := noLeaseCondition
		switch {
		case run.OwnerInstanceID != "":
			if !runLease(run).HeldBy(proposed.OwnerInstanceID, proposed.Generation, current.serverNow) {
				return runMutation{}, runstore.ErrRunLeaseLost
			}
			condition = liveLease
		case !decision || proposed.OwnerInstanceID != "" && (run.Status != "waiting" || run.Generation <= 0):
			return runMutation{}, runstore.ErrRunLeaseLost
		}
		next := proposed
		assignLease(&next, runLease(run))
		next.Revision, next.UpdatedAt = run.Revision+1, laterTime(run.UpdatedAt, current.serverNow)
		next.AdmissionState, next.QueueEnteredAt, next.ConcurrencyExempt = run.AdmissionState, run.QueueEnteredAt, run.ConcurrencyExempt
		next.CancelRequested, next.PauseRequested = run.CancelRequested, run.PauseRequested
		if decision && next.Status == "running" {
			next.PauseRequested = false
		}
		if domain.TerminalRunStatus(next.Status) {
			next.CancelRequested, next.PauseRequested = false, false
		}
		return runMutation{run: next, condition: condition}, nil
	})
	return err
}

func preservesRunEvidence(current, next domain.Run) bool {
	if len(current.Events) > len(next.Events) || len(current.Artifacts) > len(next.Artifacts) {
		return false
	}
	for i, event := range current.Events {
		if !reflect.DeepEqual(event, next.Events[i]) {
			return false
		}
	}
	for i, artifact := range current.Artifacts {
		if !reflect.DeepEqual(artifact, next.Artifacts[i]) {
			return false
		}
	}
	return true
}

func sameRunGraphIdentity(current, next domain.Run) bool {
	return current.Kind == next.Kind && current.WorkflowID == next.WorkflowID && current.CreatedAt.Equal(next.CreatedAt) &&
		current.Input == next.Input && reflect.DeepEqual(current.WorkflowSnapshot, next.WorkflowSnapshot) && reflect.DeepEqual(current.NativeAgentRoles, next.NativeAgentRoles) &&
		reflect.DeepEqual(current.ExecutionContext, next.ExecutionContext) && reflect.DeepEqual(current.RepositoryContexts(), next.RepositoryContexts())
}

func laterTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (r *RunsRepo) RequestRunCancel(id string) (domain.Run, error) { return r.requestControl(id, true) }

func (r *RunsRepo) RequestRunPause(id string) (domain.Run, error) { return r.requestControl(id, false) }

func (r *RunsRepo) requestControl(id string, cancel bool) (domain.Run, error) {
	return r.mutateRun(id, false, func(current runCommand) (runMutation, error) {
		if current.fixedAdmission != nil {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		run := current.run
		if !activeRunStatus(run.Status) {
			return runMutation{}, runstore.ErrRunDispatchClosed
		}
		if !cancel && run.CancelRequested {
			return runMutation{}, runstore.ErrRunCancelPending
		}
		if cancel == run.CancelRequested && !cancel == run.PauseRequested {
			return runMutation{run: run, unchanged: true}, nil
		}
		run.CancelRequested, run.PauseRequested = cancel, !cancel
		run.Revision++
		run.UpdatedAt = laterTime(run.UpdatedAt, current.serverNow)
		return runMutation{run: run}, nil
	})
}

func (r *RunsRepo) RunControlRequested(id string) bool {
	run, ok := r.RunState(id)
	return ok && (run.CancelRequested || run.PauseRequested)
}

func (r *RunsRepo) CancelQueuedRun(id string) (bool, error) {
	run, err := r.mutateRun(id, false, func(current runCommand) (runMutation, error) {
		if current.fixedAdmission != nil {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if current.run.Status != "queued" {
			return runMutation{unchanged: true}, nil
		}
		run := current.run
		run.Status, run.AdmissionState = "cancelled", "unstarted"
		run.Revision++
		run.UpdatedAt = laterTime(run.UpdatedAt, current.serverNow)
		return runMutation{run: run}, nil
	})
	return err == nil && run.ID != "", err
}

func (r *RunsRepo) DeleteRun(id string) error {
	_, err := r.mutateRun(id, false, func(current runCommand) (runMutation, error) {
		if r.issueDeletionEnabled && current.run.ExecutionContext.IssueID != "" {
			return runMutation{}, runstore.ErrRunDispatchClosed
		}
		if checkpoint := current.nativeCheckpoint; checkpoint != nil && checkpoint.activeAt(current.serverNow) {
			return runMutation{}, ErrNativeWorkspaceCheckpointInUse
		}
		if current.fixedAdmission != nil && current.fixedAdmission.Settled == nil {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if !domain.TerminalRunStatus(current.run.Status) {
			return runMutation{}, runstore.ErrRunDecisionStale
		}
		return runMutation{run: current.run, state: commandDeleted}, nil
	})
	return err
}
