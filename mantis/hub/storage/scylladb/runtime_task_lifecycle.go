// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"
	"strings"

	"mantis.local/mantis/hub/storage"
)

type taskWriteCommand struct {
	storage.TaskAccess
	kind, request, fingerprint string
	ownerOnly                  bool
}

type taskWriteReceipt struct {
	Fingerprint string
	Result      storage.RuntimeTask
}

const releaseTaskCommand = "release-task"

// ReleaseRuntimeTask clears the lease and its recovery ticket in the same publication as the audit note.
func (s *TenantStore) ReleaseRuntimeTask(ctx context.Context, in storage.RuntimeTaskRelease) (storage.RuntimeTask, error) {
	if !validTaskAccess(in.TaskAccess) || !storage.ValidRuntimeIdentifier(in.RequestID) || !validNodeRef(in.InputSHA256) ||
		!validLifecycleNote(in.Reason) || in.ExpectedVersion < 0 || in.LeaseGeneration < 0 {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a task, request ID and valid release reason.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRelease)
	cmd := taskWriteCommand{TaskAccess: in.TaskAccess, kind: releaseTaskCommand, request: in.RequestID, fingerprint: in.InputSHA256}
	return s.writeRuntimeTask(ctx, cmd, func(tx *runtimeMutation, held *heldTask) error {
		if held.row.RunnerRequest != "" {
			return runnerOccupied()
		}
		kind := "task_released"
		if held.actor.Owner {
			if in.ExpectedVersion == 0 || in.LeaseGeneration == 0 {
				return runtimeFault("VALIDATION", "Owner releases require the inspected version and lease generation.")
			}
			kind = "task_force_released"
		} else if err := tx.requireActive(ctx, in.ActiveTaskLease, *held); err != nil {
			return err
		}
		row := &held.row
		if in.ExpectedVersion != 0 && row.Version != in.ExpectedVersion {
			return runtimeFault("VERSION_CONFLICT", "Task changed since it was inspected.")
		}
		if row.Status != "doing" || (in.LeaseGeneration != 0 && row.Generation != in.LeaseGeneration) {
			return leaseLost()
		}
		if row.Version == math.MaxInt64 {
			return errors.New("ScyllaDB task version is exhausted")
		}
		row.Status, row.Holder, row.LeaseUntil = "todo", "", nil
		row.Version++
		tx.changes = append(tx.changes,
			Mutation{Key: leaseKey(in.Project, in.TaskID), Delete: true},
			Mutation{Key: recoveryKey(in.Project, in.TaskID), Delete: true})
		return tx.publishLifecycleNote(held, kind, kind, in.Reason)
	})
}

// AddRuntimeTaskNote publishes the note, any lease renewal, and the original response together.
func (s *TenantStore) AddRuntimeTaskNote(ctx context.Context, in storage.RuntimeTaskNoteInput) (storage.RuntimeTask, error) {
	if !validTaskAccess(in.TaskAccess) || in.LeaseGeneration < 0 || !validLifecycleNote(in.Body) ||
		(in.RequestID != "" && (!storage.ValidRuntimeIdentifier(in.RequestID) || !validNodeRef(in.InputSHA256))) {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a valid task and a non-empty note up to 16 KiB.")
	}
	switch in.Kind {
	case "progress", "decision", "question", "review":
	default:
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Use a progress, decision, question or review note.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskNote)
	cmd := taskWriteCommand{TaskAccess: in.TaskAccess, kind: storage.TaskNoteCommand, request: in.RequestID, fingerprint: in.InputSHA256}
	return s.writeRuntimeTask(ctx, cmd, func(tx *runtimeMutation, held *heldTask) error {
		if held.row.HumanOnly && !held.actor.Owner {
			return runtimeFault("FORBIDDEN", "Only the Owner can annotate a human-only task.")
		}
		if in.ClaimToken != "" || in.LeaseGeneration != 0 || (!held.actor.Owner && (held.row.Status == "doing" || in.Kind == "progress")) {
			if err := tx.requireActive(ctx, in.ActiveTaskLease, *held); err != nil {
				return err
			}
			renewTask(&held.row, held.at)
			if err := tx.observePresence(ctx, held.actor.ID, "", "", held.at); err != nil {
				return err
			}
		}
		return tx.publishLifecycleNote(held, "task_note_added", in.Kind, in.Body)
	})
}

func validLifecycleNote(body string) bool {
	return storage.ValidTaskText(body) && strings.TrimSpace(body) != "" && len(body) <= 16*1024
}

func observeRuntimeTaskWrite(ctx context.Context, snap Snapshot, cmd taskWriteCommand) (heldTask, error) {
	var held heldTask
	var err error
	access := cmd.TaskAccess
	held.actor, held.expiry, err = runtimeActor(ctx, snap, access.Project, access.Credential)
	if err != nil {
		return heldTask{}, err
	}
	if !held.actor.Owner && (cmd.ownerOnly || held.actor.Reviewer || held.actor.Scope == "read") {
		return heldTask{}, runtimeFault("FORBIDDEN", "Write permission is required for this task command.")
	}
	held.project, err = projectRecord(ctx, snap, access.Project)
	if err != nil {
		return heldTask{}, err
	}
	held.row, err = loadTaskRecord(ctx, snap, access.Project, access.TaskID)
	if err != nil {
		return heldTask{}, err
	}
	held.at, err = leaseTime(ctx, snap)
	if err != nil {
		return heldTask{}, err
	}
	if !held.actor.Owner && !held.expiry.After(held.at.Add(leaseClockMargin)) {
		return heldTask{}, runtimeFault("UNAUTHORIZED", "The Agent credential is expiring.")
	}
	return held, nil
}

func (cmd taskWriteCommand) receiptKey(actor string) string {
	return "receipt/" + cmd.kind + "/" + cmd.Project + "/" + actor + "/" + cmd.request
}

func (cmd taskWriteCommand) readReceipt(ctx context.Context, snap Snapshot, held heldTask) (storage.RuntimeTask, bool, error) {
	prior, found, err := record[taskWriteReceipt](ctx, snap, cmd.receiptKey(held.actor.ID))
	if err != nil || !found {
		return storage.RuntimeTask{}, found, err
	}
	if prior.Fingerprint != cmd.fingerprint {
		return storage.RuntimeTask{}, true, runtimeFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	row := prior.Result
	if row.ID != cmd.TaskID || row.Project != cmd.Project || row.Version < 1 || row.Version > held.row.Version ||
		row.Generation < 0 || row.Generation > held.row.Generation {
		return storage.RuntimeTask{}, true, ErrNodeIntegrity
	}
	return row, true, nil
}

func (s *TenantStore) writeRuntimeTask(ctx context.Context, cmd taskWriteCommand, apply func(*runtimeMutation, *heldTask) error) (storage.RuntimeTask, error) {
	row, err := runRuntimeMutation(ctx, s, cmd.Tenant, func(tx *runtimeMutation) (storage.RuntimeTask, error) {
		held, err := observeRuntimeTaskWrite(ctx, tx.snapshot, cmd)
		if err != nil {
			return storage.RuntimeTask{}, err
		}
		if cmd.request != "" {
			if prior, found, err := cmd.readReceipt(ctx, tx.snapshot, held); found || err != nil {
				return prior, err
			}
		}
		tx.fenceLeaseTime(held.at, held.expiry)
		if err := apply(tx, &held); err != nil {
			return storage.RuntimeTask{}, err
		}
		if cmd.request != "" {
			return held.row, tx.put(cmd.receiptKey(held.actor.ID), taskWriteReceipt{Fingerprint: cmd.fingerprint, Result: held.row})
		}
		return held.row, nil
	})
	if errors.Is(err, ErrCommitUnknown) {
		return s.reconcileRuntimeTaskWrite(ctx, cmd)
	}
	return row, err
}

func (s *TenantStore) reconcileRuntimeTaskWrite(ctx context.Context, cmd taskWriteCommand) (_ storage.RuntimeTask, resultErr error) {
	unknown := runtimeFault("COMMIT_UNKNOWN", "The task command result could not be confirmed.")
	if cmd.request == "" {
		return storage.RuntimeTask{}, unknown
	}
	snap, err := s.OpenSnapshot(ctx, cmd.Tenant)
	if err != nil {
		return storage.RuntimeTask{}, unknown
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	held, err := observeRuntimeTaskWrite(ctx, snap, cmd)
	if err == nil {
		var prior storage.RuntimeTask
		var found bool
		prior, found, err = cmd.readReceipt(ctx, snap, held)
		if err == nil && found {
			return prior, nil
		}
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) {
		return storage.RuntimeTask{}, err
	}
	return storage.RuntimeTask{}, unknown
}

func (tx *runtimeMutation) publishLifecycleNote(held *heldTask, event, kind, body string) error {
	if err := tx.event(&held.project, storage.RuntimeProjectEvent{TaskID: held.row.ID, Actor: held.actor.ID,
		Kind: event, Status: held.row.Status, At: held.at}); err != nil {
		return err
	}
	held.row.Notes = append(held.row.Notes, storage.RuntimeNote{ID: held.project.Cursor, Author: held.actor.ID,
		Kind: kind, Body: body, Created: held.at})
	if err := tx.putLeasedTask(held.row); err != nil {
		return err
	}
	return tx.put("project/"+held.project.ID, held.project)
}
