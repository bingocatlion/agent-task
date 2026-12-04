// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"strconv"

	"mantis.local/mantis/hub/storage"
)

type checkpointReceipt struct {
	Fingerprint string
	Result      storage.RuntimeTask
}

func checkpointKey(project, task string, version int64) string {
	return "checkpoint/" + project + "/" + task + "/" + strconv.FormatInt(version, 10)
}

// SaveCheckpoint updates the snapshot and extends the same lease in one publication.
func (s *TenantStore) SaveCheckpoint(ctx context.Context, lease storage.ActiveTaskLease, checkpoint storage.TaskSnapshot) (*storage.TaskLease, error) {
	row, err := s.saveCheckpoint(ctx, storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease, Snapshot: checkpoint})
	if err != nil {
		return nil, err
	}
	return currentLease(row, lease.ClaimToken), nil
}

// SaveRuntimeTaskCheckpoint supports stable request replay across Hub instances.
func (s *TenantStore) SaveRuntimeTaskCheckpoint(ctx context.Context, in storage.RuntimeTaskCheckpoint) (storage.RuntimeTask, error) {
	if hash, err := hex.DecodeString(in.InputSHA256); !storage.ValidRuntimeIdentifier(in.RequestID) || err != nil || len(hash) != 32 {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a valid request ID and input digest.")
	}
	return s.saveCheckpoint(ctx, in)
}

func (s *TenantStore) saveCheckpoint(ctx context.Context, in storage.RuntimeTaskCheckpoint) (storage.RuntimeTask, error) {
	if !validTaskAccess(in.TaskAccess) || in.ClaimToken == "" || in.LeaseGeneration < 0 {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a valid task, claim credential and lease generation.")
	}
	if _, err := storage.EncodeTaskCheckpoint(in.Snapshot); err != nil {
		return storage.RuntimeTask{}, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskSnapshot)
	fingerprint, err := in.LeaseReceiptFingerprint()
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	row, err := runRuntimeMutation(ctx, s, in.Tenant, func(tx *runtimeMutation) (storage.RuntimeTask, error) {
		held, err := observeHeldTask(ctx, tx.snapshot, in.TaskAccess)
		if err != nil {
			return storage.RuntimeTask{}, err
		}
		key := checkpointReceiptKey(in, held.actor.ID)
		if in.RequestID != "" {
			if prior, found, err := readCheckpointReceipt(ctx, tx.snapshot, in, key, fingerprint); err != nil || found {
				return prior, err
			}
		}
		if err := tx.requireActive(ctx, in.ActiveTaskLease, held); err != nil {
			return storage.RuntimeTask{}, err
		}
		renewTask(&held.row, held.at)
		if err := tx.appendCheckpoint(&held, in.Snapshot); err != nil {
			return storage.RuntimeTask{}, err
		}
		if err := tx.observePresence(ctx, held.actor.ID, "", "", held.at); err != nil {
			return storage.RuntimeTask{}, err
		}
		if err := tx.putLeasedTask(held.row); err != nil {
			return storage.RuntimeTask{}, err
		}
		if err := tx.put("project/"+in.Project, held.project); err != nil {
			return storage.RuntimeTask{}, err
		}
		if in.RequestID != "" {
			return held.row, tx.put(key, checkpointReceipt{Fingerprint: fingerprint, Result: held.row})
		}
		return held.row, nil
	})
	if !errors.Is(err, ErrCommitUnknown) {
		return row, err
	}
	return s.reconcileCheckpoint(ctx, in, fingerprint)
}

func (tx *runtimeMutation) appendCheckpoint(held *heldTask, snapshot storage.TaskSnapshot) error {
	if err := tx.writeCheckpoint(held, snapshot); err != nil {
		return err
	}
	return tx.event(&held.project, storage.RuntimeProjectEvent{TaskID: held.row.ID, Actor: held.actor.ID,
		Kind: "snapshot_saved", Status: held.row.Status, At: held.at})
}

func (tx *runtimeMutation) writeCheckpoint(held *heldTask, snapshot storage.TaskSnapshot) error {
	version := int64(1)
	if previous := held.row.Checkpoint; previous != nil {
		if previous.Version < 0 || previous.Version == math.MaxInt64 {
			return ErrNodeIntegrity
		}
		version = previous.Version + 1
	}
	checkpoint := &storage.TaskCheckpoint{Version: version, Author: held.actor.ID, Snapshot: snapshot, SavedAt: held.at}
	held.row.Checkpoint = checkpoint
	return tx.put(checkpointKey(held.project.ID, held.row.ID, version), checkpoint)
}

func checkpointReceiptKey(in storage.RuntimeTaskCheckpoint, actor string) string {
	return "receipt/" + storage.TaskCheckpointCommand + "/" + in.Project + "/" + actor + "/" + in.RequestID
}

func readCheckpointReceipt(ctx context.Context, snapshot Snapshot, in storage.RuntimeTaskCheckpoint, key, fingerprint string) (storage.RuntimeTask, bool, error) {
	prior, found, err := record[checkpointReceipt](ctx, snapshot, key)
	if err != nil || !found {
		return storage.RuntimeTask{}, found, err
	}
	if prior.Fingerprint != fingerprint {
		return storage.RuntimeTask{}, true, runtimeFault("CONFLICT", "Request ID was already used with different snapshot parameters.")
	}
	if prior.Result.ID != in.TaskID || prior.Result.Project != in.Project || prior.Result.Checkpoint == nil {
		return storage.RuntimeTask{}, true, ErrNodeIntegrity
	}
	return prior.Result, true, nil
}

func (s *TenantStore) reconcileCheckpoint(ctx context.Context, in storage.RuntimeTaskCheckpoint, fingerprint string) (_ storage.RuntimeTask, resultErr error) {
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the original snapshot request with the same identifier to reconcile the result.")
	if in.RequestID == "" {
		return storage.RuntimeTask{}, unknown
	}
	snap, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return storage.RuntimeTask{}, unknown
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	held, err := observeHeldTask(ctx, snap, in.TaskAccess)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return storage.RuntimeTask{}, err
		}
		return storage.RuntimeTask{}, unknown
	}
	result, found, err := readCheckpointReceipt(ctx, snap, in, checkpointReceiptKey(in, held.actor.ID), fingerprint)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return storage.RuntimeTask{}, err
		}
		return storage.RuntimeTask{}, unknown
	}
	if !found {
		return storage.RuntimeTask{}, unknown
	}
	return result, nil
}

func (s *TenantStore) ReadRuntimeLatestCheckpoint(ctx context.Context, in storage.TaskAccess) (_ storage.TaskCheckpoint, resultErr error) {
	snap, row, err := s.checkpointTask(ctx, in)
	if err != nil {
		return storage.TaskCheckpoint{}, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if row.Checkpoint == nil {
		return storage.TaskCheckpoint{}, runtimeFault("NOT_FOUND", "Task has no saved snapshot.")
	}
	return *row.Checkpoint, nil
}

func (s *TenantStore) ListRuntimeCheckpointHistory(ctx context.Context, in storage.TaskAccess, beforeVersion int64, limit int) (_ []storage.TaskCheckpointSummary, resultErr error) {
	if beforeVersion < 0 || limit < 1 || limit > 101 {
		return nil, runtimeFault("VALIDATION", "Supply a valid snapshot cursor and page size.")
	}
	snap, row, err := s.checkpointTask(ctx, in)
	if err != nil {
		return nil, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	out := make([]storage.TaskCheckpointSummary, 0, limit)
	if row.Checkpoint == nil {
		return out, nil
	}
	last := row.Checkpoint.Version
	if beforeVersion != 0 && beforeVersion <= last {
		last = beforeVersion - 1
	}
	for version := last; version > 0 && len(out) < limit; version-- {
		value, found, err := record[storage.TaskCheckpoint](ctx, snap, checkpointKey(in.Project, in.TaskID, version))
		if err != nil {
			return nil, err
		}
		if !found || value.Version != version {
			return nil, ErrNodeIntegrity
		}
		out = append(out, storage.TaskCheckpointSummary{Version: version, Author: value.Author, SavedAt: value.SavedAt,
			Branch: value.Snapshot.Branch, Commit: value.Snapshot.Commit})
	}
	return out, nil
}

func (s *TenantStore) checkpointTask(ctx context.Context, in storage.TaskAccess) (_ Snapshot, _ storage.RuntimeTask, resultErr error) {
	if !validTaskAccess(in) {
		return Snapshot{}, storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a valid project and task ID.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	snap, _, err := s.projectRead(ctx, in.ProjectKey, in.Credential)
	if err != nil {
		return Snapshot{}, storage.RuntimeTask{}, err
	}
	defer func() {
		if resultErr != nil {
			snap.finishSnapshotRead(ctx, &resultErr)
		}
	}()
	row, err := loadTaskRecord(ctx, snap, in.Project, in.TaskID)
	return snap, row, err
}
