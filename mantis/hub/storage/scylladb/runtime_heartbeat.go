// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

type runtimePresence struct {
	storage.RuntimePresence
	SeenAt time.Time
}

type heartbeatReceipt struct {
	Fingerprint string
	Result      storage.RuntimeTask
}

// HeartbeatRuntimeTask records an explicit heartbeat and its response in the same publication.
func (s *TenantStore) HeartbeatRuntimeTask(ctx context.Context, in storage.RuntimeTaskHeartbeat) (storage.RuntimeTask, error) {
	if !storage.ValidRuntimeIdentifier(in.RequestID) || !validNodeRef(in.InputSHA256) {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a valid request ID and input digest.")
	}
	return s.heartbeat(ctx, in)
}

// Heartbeat renews the same generation after rechecking the credential and lease.
func (s *TenantStore) Heartbeat(ctx context.Context, in storage.TaskHeartbeat) (*storage.TaskLease, error) {
	row, err := s.heartbeat(ctx, storage.RuntimeTaskHeartbeat{TaskHeartbeat: in})
	if err != nil {
		return nil, err
	}
	return currentLease(row, in.ClaimToken), nil
}

func (s *TenantStore) heartbeat(ctx context.Context, in storage.RuntimeTaskHeartbeat) (storage.RuntimeTask, error) {
	if !validProject(in.ProjectKey) || !storage.ValidRuntimeIdentifier(in.TaskID) || in.ClaimToken == "" || in.LeaseGeneration < 0 ||
		len(in.Machine) > 128 || len(in.Model) > 128 || utf8.RuneCountInString(in.Progress) > storage.TaskProgressLimit {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a valid task, lease generation and progress.")
	}
	for _, value := range []string{in.Machine, in.Model, in.Progress} {
		if !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
			return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Heartbeat text must be valid UTF-8 without zero bytes.")
		}
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskHeartbeat)
	row, err := runRuntimeMutation(ctx, s, in.Tenant, func(tx *runtimeMutation) (storage.RuntimeTask, error) {
		held, err := observeHeldTask(ctx, tx.snapshot, in.TaskAccess)
		if err != nil {
			return storage.RuntimeTask{}, err
		}
		if err := tx.requireActive(ctx, in.ActiveTaskLease, held); err != nil {
			return storage.RuntimeTask{}, err
		}
		key := heartbeatReceiptKey(in, held.actor.ID)
		if in.RequestID != "" {
			if prior, found, err := readHeartbeatReceipt(ctx, tx.snapshot, in, key, held.row); found || err != nil {
				return prior, err
			}
		}
		renewTask(&held.row, held.at)
		if err := tx.heartbeatProgress(&held.project, &held.row, held.actor.ID, strings.TrimSpace(in.Progress), held.at); err != nil {
			return storage.RuntimeTask{}, err
		}
		if err := tx.observePresence(ctx, held.actor.ID, in.Machine, in.Model, held.at); err != nil {
			return storage.RuntimeTask{}, err
		}
		if err := tx.putLeasedTask(held.row); err != nil {
			return storage.RuntimeTask{}, err
		}
		if in.RequestID != "" {
			return held.row, tx.put(key, heartbeatReceipt{Fingerprint: in.InputSHA256, Result: held.row})
		}
		return held.row, nil
	})
	if errors.Is(err, ErrCommitUnknown) {
		return s.reconcileHeartbeat(ctx, in)
	}
	return row, err
}

func heartbeatReceiptKey(in storage.RuntimeTaskHeartbeat, actor string) string {
	return "receipt/" + storage.TaskHeartbeatCommand + "/" + in.Project + "/" + actor + "/" + in.RequestID
}

func readHeartbeatReceipt(ctx context.Context, snapshot Snapshot, in storage.RuntimeTaskHeartbeat, key string, current storage.RuntimeTask) (storage.RuntimeTask, bool, error) {
	prior, found, err := record[heartbeatReceipt](ctx, snapshot, key)
	if err != nil || !found {
		return storage.RuntimeTask{}, found, err
	}
	if prior.Fingerprint != in.InputSHA256 {
		return storage.RuntimeTask{}, true, runtimeFault("CONFLICT", "Request ID was already used with different heartbeat parameters.")
	}
	if prior.Result.ID != in.TaskID || prior.Result.Project != in.Project || prior.Result.LeaseUntil == nil {
		return storage.RuntimeTask{}, true, ErrNodeIntegrity
	}
	if prior.Result.Generation != current.Generation || prior.Result.Holder != current.Holder {
		return storage.RuntimeTask{}, true, leaseLost()
	}
	return prior.Result, true, nil
}

func (s *TenantStore) reconcileHeartbeat(ctx context.Context, in storage.RuntimeTaskHeartbeat) (_ storage.RuntimeTask, resultErr error) {
	unknown := runtimeFault("COMMIT_UNKNOWN", "The heartbeat result could not be confirmed.")
	if in.RequestID == "" {
		return storage.RuntimeTask{}, unknown
	}
	snapshot, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return storage.RuntimeTask{}, unknown
	}
	defer snapshot.finishSnapshotRead(ctx, &resultErr)
	held, err := observeHeldTask(ctx, snapshot, in.TaskAccess)
	if err == nil {
		err = activeRuntimeLease(ctx, snapshot, held.row, held.actor.ID, in.ClaimToken, in.LeaseGeneration, held.at)
	}
	if err == nil {
		var result storage.RuntimeTask
		var found bool
		result, found, err = readHeartbeatReceipt(ctx, snapshot, in, heartbeatReceiptKey(in, held.actor.ID), held.row)
		if err == nil && found {
			return result, nil
		}
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) {
		return storage.RuntimeTask{}, err
	}
	return storage.RuntimeTask{}, unknown
}

func (tx *runtimeMutation) heartbeatProgress(project *runtimeProject, row *storage.RuntimeTask, agent, progress string, at time.Time) error {
	if progress == "" {
		return nil
	}
	for _, note := range row.Notes {
		if note.Kind == "progress" && note.Author == agent && note.Created.After(at.Add(-storage.TaskProgressInterval)) {
			return nil
		}
	}
	if err := tx.event(project, storage.RuntimeProjectEvent{TaskID: row.ID, Actor: agent, Kind: "task_note_added", Status: row.Status, At: at}); err != nil {
		return err
	}
	row.Notes = append(row.Notes, storage.RuntimeNote{ID: project.Cursor, Author: agent, Kind: "progress", Body: progress, Created: at})
	return tx.put("project/"+project.ID, *project)
}
