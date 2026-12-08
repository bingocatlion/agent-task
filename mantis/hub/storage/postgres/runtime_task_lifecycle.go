// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ReleaseRuntimeTask(ctx context.Context, in storage.RuntimeTaskRelease) (storage.RuntimeTask, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRelease)
	if !identifier.MatchString(in.RequestID) || !validTaskText(in.Reason) || strings.TrimSpace(in.Reason) == "" ||
		len(in.Reason) > 16*1024 || in.ExpectedVersion < 0 || in.LeaseGeneration < 0 {
		return storage.RuntimeTask{}, claimFault("VALIDATION", "Supply a task, request ID and valid release reason.")
	}
	command := runtimeTaskWrite{TaskAccess: in.TaskAccess, requestID: in.RequestID, fingerprint: in.InputSHA256, kind: "release-task"}
	return s.writeRuntimeTask(ctx, command, func(tx pgx.Tx, actor storage.RuntimeActor, now time.Time) error {
		if err := validateRuntimeRelease(ctx, tx, actor, in, now); err != nil {
			return err
		}
		updated, err := tx.Exec(ctx, `UPDATE mantis.tasks t SET status='todo',holder_id=NULL,claim_digest=NULL,lease_until=NULL,version=version+1
			WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.id=$3 AND `+noOccupation, in.Tenant, in.Project, in.TaskID)
		if err != nil {
			return err
		}
		if updated.RowsAffected() == 0 {
			return claimFault("NOT_CLAIMABLE", "Reconcile the active execution before moving this task.")
		}
		if _, err := tx.Exec(ctx, `DELETE FROM mantis.task_lease_recoveries WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3`,
			in.Tenant, in.Project, in.TaskID); err != nil {
			return err
		}
		kind := "task_released"
		if actor.Owner {
			kind = "task_force_released"
		}
		return publishLifecycleNote(ctx, tx, in.TaskAccess, actor.ID, kind, "todo", kind, in.Reason, now)
	})
}

func validateRuntimeRelease(ctx context.Context, tx pgx.Tx, actor storage.RuntimeActor, in storage.RuntimeTaskRelease, now time.Time) error {
	if actor.Owner {
		if in.ExpectedVersion == 0 || in.LeaseGeneration == 0 {
			return claimFault("VALIDATION", "Owner releases require the inspected version and lease generation.")
		}
	} else if err := requireActiveTask(ctx, tx, in.ProjectKey, in.TaskID, actor.ID, in.ClaimToken, in.LeaseGeneration, now); err != nil {
		return err
	}
	current, err := runtimeTaskInTx(ctx, tx, in.TaskAccess)
	if err != nil {
		return err
	}
	if in.ExpectedVersion != 0 && current.Version != in.ExpectedVersion {
		return claimFault("VERSION_CONFLICT", "Task changed since it was inspected.")
	}
	if current.Status != "doing" || (in.LeaseGeneration != 0 && current.Generation != in.LeaseGeneration) {
		return claimFault("LEASE_LOST", "This inspected lease is no longer current.")
	}
	return nil
}

func (s *Schema) AddRuntimeTaskNote(ctx context.Context, in storage.RuntimeTaskNoteInput) (storage.RuntimeTask, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskNote)
	if in.RequestID != "" && (!identifier.MatchString(in.RequestID) || len(in.InputSHA256) != 64) {
		return storage.RuntimeTask{}, claimFault("VALIDATION", "Supply a valid request ID and input digest.")
	}
	if !validTaskText(in.Body) || strings.TrimSpace(in.Body) == "" || len(in.Body) > 16*1024 {
		return storage.RuntimeTask{}, claimFault("VALIDATION", "Supply a valid, non-empty note up to 16 KiB.")
	}
	switch in.Kind {
	case "progress", "decision", "question", "review":
	default:
		return storage.RuntimeTask{}, claimFault("VALIDATION", "Use a progress, decision, question or review note.")
	}
	command := runtimeTaskWrite{TaskAccess: in.TaskAccess, requestID: in.RequestID, fingerprint: in.InputSHA256, kind: storage.TaskNoteCommand}
	return s.writeRuntimeTask(ctx, command, func(tx pgx.Tx, actor storage.RuntimeActor, now time.Time) error {
		current, err := runtimeTaskInTx(ctx, tx, in.TaskAccess)
		if err != nil {
			return err
		}
		if current.HumanOnly && !actor.Owner {
			return claimFault("FORBIDDEN", "Only the Owner can annotate a human-only task.")
		}
		if in.ClaimToken != "" || in.LeaseGeneration != 0 || (!actor.Owner && (current.Status == "doing" || in.Kind == "progress")) {
			if err := requireActiveTask(ctx, tx, in.ProjectKey, in.TaskID, actor.ID, in.ClaimToken, in.LeaseGeneration, now); err != nil {
				return err
			}
			if err := extendTaskLease(ctx, tx, in.TaskAccess, now); err != nil {
				return err
			}
			if err := updateAgentPresence(ctx, tx, in.Tenant, actor.ID, "", "", now); err != nil {
				return err
			}
		}
		return publishLifecycleNote(ctx, tx, in.TaskAccess, actor.ID, "task_note_added", current.Status, in.Kind, in.Body, now)
	})
}

// SaveRuntimeTaskCheckpoint commits the version, lease, presence, event and request receipt together.
func (s *Schema) SaveRuntimeTaskCheckpoint(ctx context.Context, in storage.RuntimeTaskCheckpoint) (storage.RuntimeTask, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskSnapshot)
	if !identifier.MatchString(in.RequestID) || len(in.InputSHA256) != 64 {
		return storage.RuntimeTask{}, claimFault("VALIDATION", "Supply a valid request ID and input digest.")
	}
	if err := validateActiveTask(in.ActiveTaskLease); err != nil {
		return storage.RuntimeTask{}, err
	}
	payload, err := encodeCheckpoint(in.Snapshot)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	leaseFingerprint, err := in.LeaseReceiptFingerprint()
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	command := runtimeTaskWrite{TaskAccess: in.TaskAccess, requestID: in.RequestID, fingerprint: in.InputSHA256,
		kind: storage.TaskCheckpointCommand, leaseFingerprint: leaseFingerprint}
	return s.writeRuntimeTaskWithProjection(ctx, s.pool, command, nil, func(tx pgx.Tx, actor storage.RuntimeActor, now time.Time) (storage.RuntimeTask, error) {
		return applyRuntimeLeaseWriteAndRead(ctx, tx, in.ActiveTaskLease, actor.ID, now, writeRenewedCheckpointSQL, payload)
	})
}

// HeartbeatRuntimeTask commits one explicit lease renewal and its progress receipt.
func (s *Schema) HeartbeatRuntimeTask(ctx context.Context, in storage.RuntimeTaskHeartbeat) (storage.RuntimeTask, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskHeartbeat)
	if !identifier.MatchString(in.RequestID) || len(in.InputSHA256) != 64 {
		return storage.RuntimeTask{}, claimFault("VALIDATION", "Supply a valid request ID and input digest.")
	}
	if err := validateActiveTask(in.ActiveTaskLease); err != nil {
		return storage.RuntimeTask{}, err
	}
	if err := validateTaskHeartbeat(in.TaskHeartbeat); err != nil {
		return storage.RuntimeTask{}, err
	}
	progress := strings.TrimSpace(in.Progress)
	command := runtimeTaskWrite{TaskAccess: in.TaskAccess, requestID: in.RequestID, fingerprint: in.InputSHA256, kind: storage.TaskHeartbeatCommand}
	return s.writeRuntimeTaskWithProjection(ctx, s.pool, command, nil, func(tx pgx.Tx, actor storage.RuntimeActor, now time.Time) (storage.RuntimeTask, error) {
		if progress == "" {
			return applyRuntimeLeaseWriteAndRead(ctx, tx, in.ActiveTaskLease, actor.ID, now, heartbeatPresenceSQL, in.Machine, in.Model)
		}
		return applyRuntimeLeaseWriteAndRead(ctx, tx, in.ActiveTaskLease, actor.ID, now, heartbeatPresenceSQL+appendHeartbeatProgressSQL,
			in.Machine, in.Model, progress, storage.TaskProgressInterval.Milliseconds())
	})
}

// The keyed writer already holds the project lock and checked credential expiry
// at now. Derive every effect from the active lease updated by this statement.
func applyRuntimeLeaseWriteAndRead(ctx context.Context, tx pgx.Tx, in storage.ActiveTaskLease, agent string, now time.Time, effects string, extra ...any) (storage.RuntimeTask, error) {
	const active = authorizedLeaseObservedSQL + renewLeaseUpdateSQL + renewedLeaseColumnsSQL
	args := []any{in.Tenant, in.Project, in.TaskID, agent, credentialDigest(in.ClaimToken),
		in.LeaseGeneration, now, storage.DefaultTaskLease.Milliseconds()}
	var batch pgx.Batch
	batch.Queue(active+effects+` SELECT EXISTS(SELECT 1 FROM renewed)`, append(args, extra...)...).QueryRow(func(row pgx.Row) error {
		var renewed bool
		if err := row.Scan(&renewed); err != nil {
			return err
		}
		return checkActiveLease(renewed)
	})
	// A separate SQL statement keeps the projection on the updated lease
	// and notes while sharing the same network round trip.
	var out storage.RuntimeTask
	batch.Queue(readRuntimeTaskDetailSQL, in.Tenant, in.Project, in.TaskID, 100).QueryRow(func(row pgx.Row) error {
		var err error
		out, err = scanRuntimeTaskDetail(row)
		return err
	})
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return storage.RuntimeTask{}, err
	}
	return out, nil
}
