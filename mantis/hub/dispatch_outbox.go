// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage/sqlite"
)

// RunnerDispatchRef identifies the committed reservation that owns an outbox entry.
type RunnerDispatchRef struct {
	Project   string
	RequestID string
}

// RunnerDispatchWork carries the original reservation and its current Agent authority.
type RunnerDispatchWork struct {
	Actor      Actor
	Dispatch   Dispatch
	ClaimID    string
	CanAdvance bool
}

const runnerOutboxLease = 15 * time.Second

// PendingRunnerDispatches lists ready reservations for the worker's configured platform.
func (s *Store) PendingRunnerDispatches(ctx context.Context, platform string) ([]RunnerDispatchRef, error) {
	rows, err := sqlite.ListPendingRunnerOutbox(ctx, s.db, platform, s.now().UnixMilli())
	if err != nil {
		return nil, err
	}
	var refs []RunnerDispatchRef
	for _, row := range rows {
		refs = append(refs, RunnerDispatchRef(row))
	}
	return refs, nil
}

// ClaimRunnerDispatch serializes per-request work across all Hub instances.
func (s *Store) ClaimRunnerDispatch(ctx context.Context, platform string, ref RunnerDispatchRef) (RunnerDispatchWork, error) {
	return inTx(ctx, s.db, func(tx *sql.Tx) (RunnerDispatchWork, error) {
		d, err := getDispatch(ctx, tx, ref.Project, ref.RequestID)
		work := RunnerDispatchWork{Dispatch: d.Dispatch}
		if err != nil || d.Terminal() || !d.KeyedCreation() || d.Target == nil || d.Target.BaseURL != platform {
			return work, err
		}
		now := s.now()
		if !d.CancelRequested {
			actor, digest, err := sqlite.ReadRunnerOutboxAuthority(ctx, tx, ref.Project, d.RunnerDispatchRecord, now.UnixMilli())
			work.Actor = runtimeActor(actor, "")
			work.Actor.credentialHash = digest
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return work, err
			}
			work.CanAdvance = err == nil
		}
		claim := randomID("outbox_")
		changed, err := sqlite.ClaimRunnerOutbox(ctx, tx, sqlite.RunnerOutboxRef(ref), platform, claim,
			now.UnixMilli(), now.Add(runnerOutboxLease).UnixMilli())
		if err != nil {
			return work, err
		}
		if changed {
			work.ClaimID = claim
		} else {
			work.Dispatch.Reconciling = true
		}
		return work, nil
	})
}

// ReleaseRunnerDispatch clears only the exact claim acquired by this worker.
func (s *Store) ReleaseRunnerDispatch(ctx context.Context, ref RunnerDispatchRef, claim string) error {
	return sqlite.ReleaseRunnerOutbox(ctx, s.db, sqlite.RunnerOutboxRef(ref), claim)
}

// ObserveRunnerDispatch records verified reconciliation under the worker's exact outbox claim.
func (s *Store) ObserveRunnerDispatch(ctx context.Context, ref RunnerDispatchRef, claim string, observed DispatchUpdate) (Dispatch, error) {
	return inTx(ctx, s.db, func(tx *sql.Tx) (Dispatch, error) {
		d, err := controlDispatch(ctx, tx, ref.Project, ref.RequestID)
		if err != nil || d.Terminal() {
			return d.Dispatch, err
		}
		now := s.now().UnixMilli()
		current, err := sqlite.RunnerOutboxClaimCurrent(ctx, tx, sqlite.RunnerOutboxRef(ref), claim, now)
		if err != nil {
			return Dispatch{}, err
		}
		if !current {
			return Dispatch{}, fault("LEASE_LOST", "Another worker owns the Runner outbox entry.")
		}
		in := DispatchControlInput{Project: ref.Project, RequestID: ref.RequestID}
		err = recordDispatchObservation(ctx, tx, Actor{ID: "system"}, &d, in, observed, now, false)
		return d.Dispatch, err
	})
}
