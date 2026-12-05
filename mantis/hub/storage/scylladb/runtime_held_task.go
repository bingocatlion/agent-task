// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"time"

	"mantis.local/mantis/hub/storage"
)

type heldTask struct {
	project    runtimeProject
	row        storage.RuntimeTask
	actor      storage.RuntimeActor
	expiry, at time.Time
}

func validTaskAccess(in storage.TaskAccess) bool {
	return validProject(in.ProjectKey) && storage.ValidRuntimeIdentifier(in.TaskID)
}

func observeHeldTask(ctx context.Context, snap Snapshot, in storage.TaskAccess) (heldTask, error) {
	actor, expiry, err := worker(ctx, snap, in.Project, in.Credential)
	if err != nil {
		return heldTask{}, err
	}
	return observeAuthorizedHeldTask(ctx, snap, in, actor, expiry)
}

// observeAuthorizedHeldTask observes the target after the caller authenticates the worker.
func observeAuthorizedHeldTask(ctx context.Context, snap Snapshot, in storage.TaskAccess, actor storage.RuntimeActor, expiry time.Time) (heldTask, error) {
	held := heldTask{actor: actor, expiry: expiry}
	var err error
	held.project, err = projectRecord(ctx, snap, in.Project)
	if err != nil {
		return heldTask{}, err
	}
	held.row, err = loadTaskRecord(ctx, snap, in.Project, in.TaskID)
	if err != nil {
		return heldTask{}, err
	}
	held.at, err = leaseTime(ctx, snap)
	if err != nil {
		return heldTask{}, err
	}
	if !held.expiry.After(held.at.Add(leaseClockMargin)) {
		return heldTask{}, runtimeFault("UNAUTHORIZED", "The Agent credential is expiring.")
	}
	return held, nil
}

func (tx *runtimeMutation) requireActive(ctx context.Context, in storage.ActiveTaskLease, held heldTask) error {
	if err := activeRuntimeLease(ctx, tx.snapshot, held.row, held.actor.ID, in.ClaimToken, in.LeaseGeneration, held.at); err != nil {
		return err
	}
	tx.fenceHeldTask(held, time.Time{})
	return nil
}

func (tx *runtimeMutation) fenceHeldTask(held heldTask, ticketExpiry time.Time) {
	cutoff := earlierTime(*held.row.LeaseUntil, held.expiry)
	if !ticketExpiry.IsZero() {
		cutoff = earlierTime(cutoff, ticketExpiry)
	}
	tx.deadline = cutoff.Add(-leaseClockMargin)
	tx.fenceLeaseTime(held.at, cutoff)
}

func earlierTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func renewTask(row *storage.RuntimeTask, at time.Time) {
	until := at.Add(storage.DefaultTaskLease)
	if until.After(*row.LeaseUntil) {
		row.LeaseUntil = &until
	}
}

func (tx *runtimeMutation) observePresence(ctx context.Context, agent, machine, model string, at time.Time) error {
	key := "presence/" + agent
	presence, _, err := record[runtimePresence](ctx, tx.snapshot, key)
	if err != nil {
		return err
	}
	presence.SeenAt = at
	if machine != "" {
		presence.Machine = machine
	}
	if model != "" {
		presence.Model = model
	}
	return tx.put(key, presence)
}
