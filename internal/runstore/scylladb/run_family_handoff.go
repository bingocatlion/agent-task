// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

var (
	ErrRunFamilyOwnsExecution   = errors.New("the ScyllaDB run command transferred execution to its run family")
	ErrRunFamilyHandoffConflict = errors.New("the ScyllaDB run family handoff does not match the original authorization")
)

const runFamilyHandoffLimit = 8 * 1024

// RunFamilyHandoff is the durable handle from the original Run command.
// A successor can use it to complete initialization without extending a lease.
type RunFamilyHandoff struct {
	RunID     string
	Operation gocql.UUID
}

type runFamilyHandoffRecord struct {
	Handle      RunFamilyHandoff
	First       WorkerClaimGuard
	Slot        FixedAdmissionTicket
	Owner       string
	Generation  int
	UntilMS     int64
	FromVersion int64
	SourceProof string
}

func (h runFamilyHandoffRecord) valid() bool {
	_, err := commandAddress(h.Handle.RunID)
	return err == nil && h.Handle.RunID == h.First.RunID && h.Handle.RunID == h.Slot.RunID &&
		validWorkerClaimGuard(h.First) && validFixedWorkerLeaseOperation(h.First, h.Handle.Operation) &&
		h.Slot.State == FixedAdmissionHeld && h.Slot.Sequence > 0 && h.Slot.Epoch > 0 &&
		h.Slot.Version > 0 && validRunnerID(h.Slot.RunnerID) && h.Slot.OperationID != (gocql.UUID{}) &&
		h.FromVersion > 0 && h.FromVersion < math.MaxInt64 && validWorkerClaimOwner(h.Owner) &&
		h.Generation > 0 && h.Generation <= math.MaxInt32 && h.UntilMS > 0 && validIssueDispatchDigest(h.SourceProof)
}

type runFamilySource struct {
	commandState, status, project, key, fingerprint, owner string
	version, generation, until                             int64
	op                                                     gocql.UUID
	graph, admission, claim, receipt                       []byte
}

func (s runFamilySource) proof() string {
	return issueDispatchDigest(fmt.Appendf(nil, "%s/%s/%s/%q/%q/%q",
		artifactDigest(s.graph), artifactDigest(s.admission), artifactDigest(s.claim), s.project, s.key, s.fingerprint))
}

func (r *RunsRepo) readRunFamilySource(ctx context.Context, id string) (runFamilySource, error) {
	if !r.familyHandoff {
		return runFamilySource{}, runstore.ErrRunDispatchNotFound
	}
	address, err := commandAddress(id)
	if err != nil {
		return runFamilySource{}, err
	}
	var source runFamilySource
	q := "SELECT command_state,run_status,project_id,dispatch_key,fingerprint,lease_owner,command_version,lease_generation," +
		"lease_until_ms,operation_id,run_payload,fixed_admission,worker_claim,family_handoff FROM " + r.table + " WHERE command_id=?"
	err = r.query(ctx, q, address).Consistency(gocql.LocalSerial).Scan(
		&source.commandState, &source.status, &source.project, &source.key, &source.fingerprint, &source.owner, &source.version,
		&source.generation, &source.until, &source.op, &source.graph, &source.admission, &source.claim, &source.receipt)
	if errors.Is(err, gocql.ErrNotFound) {
		err = runstore.ErrRunDispatchNotFound
	}
	return source, err
}

func freshFamilyRoot(run domain.Run) bool {
	if !validFamilyRoot(run) || run.Status != "running" || run.CancelRequested || run.PauseRequested {
		return false
	}
	var nested bool
	for _, definition := range run.WorkflowSnapshot.Nodes {
		node := run.Nodes[definition.ID]
		if node == nil || node.Attempt != 0 || node.Status != "pending" || node.ChildRunID != "" {
			return false
		}
		nested = nested || definition.Type == "sop" && strings.TrimSpace(definition.SOPWorkflowID) != ""
	}
	return nested
}

// BeginRunFamilyHandoff freezes the original execution command under its
// current Worker lease. Existing dispatch and Runner slot evidence is retained.
func (r *RunsRepo) BeginRunFamilyHandoff(ctx context.Context, fence FixedWorkerLeaseFence, op gocql.UUID) (RunFamilyHandoff, error) {
	if !r.familyHandoff || !validFixedWorkerLeaseOperation(fence.FirstClaim, op) {
		return RunFamilyHandoff{}, ErrRunFamilyHandoffConflict
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	handle := RunFamilyHandoff{RunID: fence.FirstClaim.RunID, Operation: op}
	for range workerClaimCASAttempts {
		command, err := r.loadFixedWorkerLeaseCommand(ctx, fence.FirstClaim, true)
		if errors.Is(err, ErrRunFamilyOwnsExecution) {
			return r.replayFamilyHandoff(ctx, fence, handle)
		}
		if err != nil {
			return RunFamilyHandoff{}, err
		}
		if err := validateFixedWorkerLeaseCommand(command, fence); err != nil {
			return RunFamilyHandoff{}, err
		}
		if !freshFamilyRoot(command.run) || command.nativeScript != nil || command.nativeApproval != nil ||
			command.nativeCheckpoint != nil || command.workspaceCleanup != nil || command.version == math.MaxInt64 {
			return RunFamilyHandoff{}, ErrRunFamilyHandoffConflict
		}
		source, err := r.readRunFamilySource(ctx, handle.RunID)
		if err != nil {
			return RunFamilyHandoff{}, err
		}
		if source.version != command.version {
			continue
		}
		if source.commandState != commandActive || len(source.receipt) != 0 {
			return RunFamilyHandoff{}, ErrRunFamilyHandoffConflict
		}
		record := runFamilyHandoffRecord{Handle: handle, First: fence.FirstClaim, Slot: command.workerClaim.Ticket,
			Owner: fence.WorkerID, Generation: fence.Generation, UntilMS: deadlineMillis(command.run.LeaseUntil),
			FromVersion: command.version, SourceProof: source.proof()}
		if !record.valid() {
			return RunFamilyHandoff{}, ErrRunFamilyHandoffConflict
		}
		body, err := json.Marshal(record)
		if err != nil {
			return RunFamilyHandoff{}, err
		}
		q := "UPDATE " + r.table + " SET command_state=?,command_version=?,operation_id=?,family_handoff=? WHERE command_id=?" +
			" IF command_state=? AND command_version=? AND lease_owner=? AND lease_generation=?" + string(liveLease)
		applied, err := r.cas(ctx, q, commandFamily, record.FromVersion+1, op, body, command.address,
			commandActive, record.FromVersion, record.Owner, int64(record.Generation))
		if err != nil {
			check, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			result, readErr := r.replayFamilyHandoff(check, fence, handle)
			stop()
			if readErr == nil {
				return result, nil
			}
			return RunFamilyHandoff{}, errors.Join(ErrRunCommitUnknown, err, readErr)
		}
		if applied {
			return handle, nil
		}
	}
	return RunFamilyHandoff{}, ErrRunFamilyHandoffConflict
}

func (r *RunsRepo) replayFamilyHandoff(ctx context.Context, fence FixedWorkerLeaseFence, expected RunFamilyHandoff) (RunFamilyHandoff, error) {
	_, record, err := r.readRunFamilyHandoff(ctx, expected.RunID)
	if err != nil {
		return RunFamilyHandoff{}, err
	}
	if record.Handle != expected || record.First != fence.FirstClaim || record.Owner != fence.WorkerID || record.Generation != fence.Generation {
		return RunFamilyHandoff{}, ErrRunFamilyHandoffConflict
	}
	return record.Handle, nil
}

func (r *RunsRepo) readRunFamilyHandoff(ctx context.Context, id string) (runFamilySource, runFamilyHandoffRecord, error) {
	source, err := r.readRunFamilySource(ctx, id)
	if err != nil {
		return runFamilySource{}, runFamilyHandoffRecord{}, err
	}
	var h runFamilyHandoffRecord
	if source.commandState != commandFamily {
		return runFamilySource{}, h, runstore.ErrRunDispatchNotFound
	}
	if len(source.receipt) == 0 || len(source.receipt) > runFamilyHandoffLimit || json.Unmarshal(source.receipt, &h) != nil ||
		!h.valid() || h.Handle.RunID != id || h.Handle.Operation != source.op || h.FromVersion+1 != source.version ||
		h.Owner != source.owner || int64(h.Generation) != source.generation || h.UntilMS != source.until ||
		len(source.graph) == 0 || len(source.graph) > maxRunGraphBytes || source.proof() != h.SourceProof {
		return runFamilySource{}, runFamilyHandoffRecord{}, ErrRunFamilyHandoffConflict
	}
	return source, h, nil
}

func (s runFamilySource) root(h runFamilyHandoffRecord) (domain.Run, error) {
	var root domain.Run
	if decodeRunGraph(s.graph, &root) != nil || root.ID != h.Handle.RunID ||
		root.ExecutionContext.ProjectID != s.project || root.ExecutionContext.ExecutionRunnerID != h.Slot.RunnerID ||
		root.Status != s.status || !freshFamilyRoot(root) {
		return domain.Run{}, ErrRunFamilyHandoffConflict
	}
	assignLease(&root, runstore.Lease{Owner: h.Owner, Generation: h.Generation, Until: time.UnixMilli(h.UntilMS).UTC()})
	return root, nil
}

// ReadRunFamilyHandoff recovers the original handle for a known Run without
// assigning a new owner or granting the caller its original lease.
func (r *RunsRepo) ReadRunFamilyHandoff(ctx context.Context, id string) (RunFamilyHandoff, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	_, record, err := r.readRunFamilyHandoff(ctx, id)
	return record.Handle, err
}

// ResumeRunFamilyHandoff installs the captured root and lease exactly once.
// The old command stays frozen even when initialization is interrupted.
func (r *RunsRepo) ResumeRunFamilyHandoff(ctx context.Context, handle RunFamilyHandoff) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	source, record, err := r.readRunFamilyHandoff(ctx, handle.RunID)
	if err != nil {
		return domain.Run{}, err
	}
	if record.Handle != handle {
		return domain.Run{}, ErrRunFamilyHandoffConflict
	}
	if root, readErr := r.families.readHandoffRoot(ctx, record); !errors.Is(readErr, gocql.ErrNotFound) {
		return root, readErr
	}
	root, err := source.root(record)
	if err != nil {
		return domain.Run{}, err
	}
	if err := r.families.initializeRoot(ctx, root, &record); err != nil {
		return domain.Run{}, err
	}
	return r.families.readHandoffRoot(ctx, record)
}

func (r *RunsRepo) replayFamilyDispatch(ctx context.Context, dispatch runstore.Dispatch, runner string) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	id, err := runIDForCommand(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil {
		return domain.Run{}, err
	}
	source, record, err := r.readRunFamilyHandoff(ctx, id)
	if err != nil {
		return domain.Run{}, err
	}
	if source.project != dispatch.ProjectID || source.key != dispatch.DispatchKey || dispatch.Fingerprint != "" && source.fingerprint != dispatch.Fingerprint {
		return domain.Run{}, runstore.ErrRunDispatchConflict
	}
	if runner != "" && record.Slot.RunnerID != runner {
		return domain.Run{}, ErrFixedRunAdmissionConflict
	}
	return r.readPublicFamilyRoot(ctx, source, record)
}

// A sealed source stays readable until the Worker publishes the family head.
// readHandoffRoot reports an integrity error if an existing head loses its graph.
func (r *RunsRepo) readPublicFamilyRoot(ctx context.Context, source runFamilySource, record runFamilyHandoffRecord) (domain.Run, error) {
	root, err := r.families.readHandoffRoot(ctx, record)
	if errors.Is(err, gocql.ErrNotFound) {
		root, err = source.root(record)
	}
	assignLease(&root, runstore.Lease{})
	return root, err
}
