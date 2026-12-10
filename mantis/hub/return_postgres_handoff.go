// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func returnedHandoffFingerprint(tenant string, in HandoffInput) (string, error) {
	command := storage.TaskHandoff{
		ActiveTaskLease: storage.ActiveTaskLease{
			TaskAccess: storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: in.Project}, TaskID: in.TaskID},
			ClaimToken: in.ClaimToken, LeaseGeneration: in.LeaseGeneration,
		},
		ToStatus: in.ToStatus, Note: in.Note, Snapshot: in.Snapshot, ClaimNext: in.ClaimNext, RequestID: in.RequestID,
	}
	return command.ReceiptFingerprint()
}

func (s *Store) resolveReturnedPostgresHandoff(ctx context.Context, tx *sql.Tx, actor Actor, in HandoffInput, fingerprint string, now int64, readbackOnly bool) (HandoffResult, error) {
	tenant, receipt, err := sqlite.ReadReturnedHandoffReceipt(ctx, tx, in.Project, actor.ID, in.RequestID)
	if err != nil {
		return HandoffResult{}, err
	}
	nativeFingerprint, err := returnedHandoffFingerprint(tenant, in)
	if err != nil {
		return HandoffResult{}, err
	}
	if nativeFingerprint != receipt.Fingerprint {
		return HandoffResult{}, fault("CONFLICT", "Request ID was used for a different handoff.")
	}
	var recorded storage.TaskHandoffResult
	if err := json.Unmarshal(receipt.Body, &recorded); err != nil {
		return HandoffResult{}, err
	}
	if recorded.TaskID != in.TaskID {
		return HandoffResult{}, errors.New("a returned PostgreSQL handoff receipt has conflicting task coordinates")
	}
	task := TaskDetail{Task: Task{ID: in.TaskID, Project: in.Project}}
	if canReadCredentialTask(ctx, actor, in.Project, in.TaskID) {
		task, err = taskInTx(ctx, tx, in.Project, in.TaskID)
		if err != nil {
			return HandoffResult{}, err
		}
		if recorded.Checkpoint != nil {
			task.Snapshot, task.SnapshotAuthor = &recorded.Checkpoint.Snapshot, recorded.Checkpoint.Author
		}
	}
	task.Status, task.Version, task.ClaimedBy, task.LeaseUntil = recorded.Status, recorded.Version, "", nil
	task.SubmissionRevision = int(recorded.SubmissionRevision)
	out := HandoffResult{Task: task}
	if !in.ClaimNext {
		return out, nil
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "handoff-next", RequestID: in.RequestID}
	found, lost, err := replayReturnedPostgresNext(ctx, tx, actor, in, key)
	if err != nil || found {
		out.NextLeaseLost = lost
		return out, err
	}
	writer := sqlite.Receipts(tx)
	prior, found, err := writer.Find(ctx, key)
	if err != nil {
		return out, err
	}
	if found {
		out.Next, err = s.replayClaim(ctx, tx, actor, key, fingerprint, prior, now)
		if err != nil && PublicFault(err).Code == "LEASE_LOST" {
			out.NextLeaseLost = true
			return out, nil
		}
		return out, err
	}
	if readbackOnly {
		return HandoffResult{}, errSQLiteReceiptMissing
	}
	out.Next, err = s.claimTx(ctx, tx, actor, ClaimInput{Project: in.Project}, "", now)
	if err != nil {
		return out, err
	}
	return out, saveClaimReceipt(ctx, writer, actor, key, fingerprint, out.Next)
}

func replayReturnedPostgresNext(ctx context.Context, tx *sql.Tx, actor Actor, in HandoffInput, key storage.CommandKey) (bool, bool, error) {
	tenant, receipt, found, err := sqlite.FindReturnedClaimReceipt(ctx, tx, key)
	if err != nil || !found {
		return found, false, err
	}
	fingerprint, err := returnedHandoffFingerprint(tenant, in)
	if err != nil {
		return true, false, err
	}
	if receipt.Fingerprint != fingerprint {
		return true, false, fault("CONFLICT", "Request ID was used for a different handoff.")
	}
	if receipt.CredentialFingerprint != actor.credentialHash {
		return true, true, nil
	}
	empty, err := storage.ArchivedClaimIsEmpty(receipt.Body, actor.claimReceiptKey, tenant, key)
	return true, err == nil && !empty, err
}
