// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"
	"strings"

	"mantis.local/mantis/hub/storage"
)

var _ storage.TaskLeases = (*TenantStore)(nil)

type runtimeHandoffReceipt struct {
	Fingerprint string
	Result      storage.TaskHandoffResult
}

type runtimeSubmission struct {
	Actor, CredentialKey string
	Revision             int64
}

func submissionKey(project, task string) string { return "submission/" + project + "/" + task }

func handoffKey(in storage.TaskHandoff, actor string) string {
	return "receipt/task-handoff/" + in.Project + "/" + actor + "/" + in.RequestID
}

// Handoff commits the current task, then resolves an optional continuation under its own receipt.
func (s *TenantStore) Handoff(ctx context.Context, in storage.TaskHandoff) (storage.TaskHandoffResult, error) {
	if !validTaskAccess(in.TaskAccess) || in.ClaimToken == "" || in.LeaseGeneration < 0 || !storage.ValidRuntimeIdentifier(in.RequestID) ||
		!storage.ValidTaskText(in.Note) || strings.TrimSpace(in.Note) == "" || len(in.Note) > 16*1024 ||
		(in.ToStatus != "review" && in.ToStatus != "blocked" && in.ToStatus != "todo") {
		return storage.TaskHandoffResult{}, runtimeFault("VALIDATION", "Supply a valid lease, request ID, note and handoff status.")
	}
	if in.Snapshot != nil {
		if _, err := storage.EncodeTaskCheckpoint(*in.Snapshot); err != nil {
			return storage.TaskHandoffResult{}, err
		}
	}
	fingerprint, err := in.ReceiptFingerprint()
	if err != nil {
		return storage.TaskHandoffResult{}, err
	}
	ctx = storage.WithTaskHandoffOperation(ctx, in.Project, in.TaskID, in.ClaimNext, in.Snapshot != nil)
	out, err := runRuntimeMutation(ctx, s, in.Tenant, func(tx *runtimeMutation) (storage.TaskHandoffResult, error) {
		held, err := observeHeldTask(ctx, tx.snapshot, in.TaskAccess)
		if err != nil {
			return storage.TaskHandoffResult{}, err
		}
		if prior, found, err := readHandoffReceipt(ctx, tx.snapshot, in, held.actor.ID, fingerprint); err != nil || found {
			return prior, err
		}
		if err := tx.requireActive(ctx, in.ActiveTaskLease, held); err != nil {
			return storage.TaskHandoffResult{}, err
		}
		return tx.publishHandoff(&held, in, fingerprint)
	})
	if errors.Is(err, ErrCommitUnknown) {
		out, err = s.reconcileHandoff(ctx, in, fingerprint)
	}
	if err != nil || !in.ClaimNext {
		return out, err
	}
	cmd := storage.TaskClaimCommand{ProjectKey: in.ProjectKey, Credential: in.Credential, RequestID: in.RequestID, Labels: []string{}}
	nextCtx := storage.WithTaskCredentialOperation(ctx, in.Project, "", storage.CredentialTaskClaim)
	out.Next, err = s.claimWithFingerprint(nextCtx, cmd, "handoff-next", fingerprint)
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && fault.Code == "LEASE_LOST" {
		out.NextLeaseLost = true
		return out, nil
	}
	if err != nil {
		return storage.TaskHandoffResult{}, err
	}
	return out, nil
}

func (tx *runtimeMutation) publishHandoff(held *heldTask, in storage.TaskHandoff, fingerprint string) (storage.TaskHandoffResult, error) {
	var empty storage.TaskHandoffResult
	row := &held.row
	if row.Version == math.MaxInt64 || (in.ToStatus == "review" && row.Revision == math.MaxInt64) {
		return empty, ErrNodeIntegrity
	}
	row.Status, row.Holder, row.LeaseUntil = in.ToStatus, "", nil
	row.Version++
	if in.ToStatus == "review" {
		row.Revision++
		if err := tx.put(submissionKey(in.Project, in.TaskID), runtimeSubmission{Actor: held.actor.ID,
			Revision: row.Revision, CredentialKey: credentialKey(in.Credential)}); err != nil {
			return empty, err
		}
	}
	if in.Snapshot != nil {
		if err := tx.writeCheckpoint(held, *in.Snapshot); err != nil {
			return empty, err
		}
	}
	if err := tx.event(&held.project, storage.RuntimeProjectEvent{TaskID: row.ID, Actor: held.actor.ID,
		Kind: "task_handoff", Status: row.Status, At: held.at}); err != nil {
		return empty, err
	}
	row.Notes = append(row.Notes, storage.RuntimeNote{ID: held.project.Cursor, Author: held.actor.ID, Kind: "handoff", Body: in.Note, Created: held.at})
	if err := tx.putLeasedTask(*row); err != nil {
		return empty, err
	}
	if err := tx.put("project/"+in.Project, held.project); err != nil {
		return empty, err
	}
	tx.changes = append(tx.changes, Mutation{Key: leaseKey(in.Project, in.TaskID), Delete: true},
		Mutation{Key: recoveryKey(in.Project, in.TaskID), Delete: true})
	out := storage.TaskHandoffResult{TaskID: row.ID, Status: row.Status, Version: row.Version, SubmissionRevision: row.Revision, Checkpoint: row.Checkpoint}
	return out, tx.put(handoffKey(in, held.actor.ID), runtimeHandoffReceipt{Fingerprint: fingerprint, Result: out})
}

func readHandoffReceipt(ctx context.Context, snap Snapshot, in storage.TaskHandoff, actor, fingerprint string) (storage.TaskHandoffResult, bool, error) {
	prior, found, err := record[runtimeHandoffReceipt](ctx, snap, handoffKey(in, actor))
	if err != nil || !found {
		return storage.TaskHandoffResult{}, found, err
	}
	if prior.Fingerprint != fingerprint {
		return storage.TaskHandoffResult{}, true, runtimeFault("CONFLICT", "Request ID was used for a different handoff.")
	}
	out := prior.Result
	if out.TaskID != in.TaskID || out.Status != in.ToStatus || out.Version <= 0 || out.Next != nil || out.NextLeaseLost {
		return storage.TaskHandoffResult{}, true, ErrNodeIntegrity
	}
	return out, true, nil
}

func (s *TenantStore) reconcileHandoff(ctx context.Context, in storage.TaskHandoff, fingerprint string) (_ storage.TaskHandoffResult, resultErr error) {
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the original handoff with the same identifier to reconcile the result.")
	snap, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return storage.TaskHandoffResult{}, unknown
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	held, err := observeHeldTask(ctx, snap, in.TaskAccess)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return storage.TaskHandoffResult{}, err
		}
		return storage.TaskHandoffResult{}, unknown
	}
	out, found, err := readHandoffReceipt(ctx, snap, in, held.actor.ID, fingerprint)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return storage.TaskHandoffResult{}, err
		}
		return storage.TaskHandoffResult{}, unknown
	}
	if !found {
		return storage.TaskHandoffResult{}, unknown
	}
	return out, nil
}
