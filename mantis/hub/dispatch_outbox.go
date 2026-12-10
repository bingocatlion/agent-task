// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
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
	claim := randomID("outbox_")
	apply := func(tx *sql.Tx, recoverOnly bool) (RunnerDispatchWork, error) {
		d, err := getDispatch(ctx, tx, ref.Project, ref.RequestID)
		work := RunnerDispatchWork{Dispatch: d.Dispatch}
		if err != nil || d.Terminal() || !d.KeyedCreation() || d.Target == nil || d.Target.BaseURL != platform {
			return work, err
		}
		now := s.now()
		if recoverOnly {
			current, err := sqlite.RunnerOutboxClaimCurrent(ctx, tx, sqlite.RunnerOutboxRef(ref), claim, now.UnixMilli())
			if err != nil || !current {
				return RunnerDispatchWork{}, err
			}
		}
		if !d.CancelRequested {
			actor, digest, err := sqlite.ReadRunnerOutboxAuthority(ctx, tx, ref.Project, d.RunnerDispatchRecord, now.UnixMilli())
			work.Actor = runtimeActor(actor, "")
			work.Actor.credentialHash = digest
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return work, err
			}
			work.CanAdvance = err == nil
		}
		if recoverOnly {
			work.ClaimID = claim
			return work, nil
		}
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
	}
	out, err := commandTx(ctx, s.db, ref.RequestID, func(tx *sql.Tx) (RunnerDispatchWork, error) {
		return apply(tx, false)
	})
	var uncertain *Fault
	if !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" {
		return out, err
	}
	if ctx.Err() == nil {
		recovered, readErr := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (RunnerDispatchWork, error) {
			return apply(tx, true)
		})
		if readErr == nil && recovered.ClaimID != "" {
			return recovered, nil
		}
	}
	if ctx.Err() != nil {
		return RunnerDispatchWork{}, storage.ReleaseAbandonedRunnerClaim(ctx, uncertain, func(cleanup context.Context) error {
			return s.ReleaseRunnerDispatch(cleanup, ref, claim)
		})
	}
	return RunnerDispatchWork{}, uncertain
}

// MayStartRunnerDispatch rechecks the claimed reservation before requesting a new upstream run.
func (s *Store) MayStartRunnerDispatch(ctx context.Context, platform string, ref RunnerDispatchRef, claim string) (bool, error) {
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (bool, error) {
		d, err := getDispatch(ctx, tx, ref.Project, ref.RequestID)
		if err != nil || !d.KeyedCreation() || d.Terminal() || d.RunID != "" || d.CancelRequested ||
			d.Target == nil || d.Target.BaseURL != platform {
			return false, err
		}
		now := s.now().UnixMilli()
		current, err := sqlite.RunnerOutboxClaimCurrent(ctx, tx, sqlite.RunnerOutboxRef(ref), claim, now)
		if err != nil || !current {
			return false, err
		}
		actor, digest, err := sqlite.ReadRunnerOutboxAuthority(ctx, tx, ref.Project, d.RunnerDispatchRecord, now)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil || !d.Automatic {
			return err == nil, err
		}
		version, err := sqlite.RunnerOutboxPolicyVersion(ctx, tx, sqlite.RunnerOutboxRef(ref))
		if err != nil {
			return false, err
		}
		if version == 0 {
			// Old reservations lacked a generation. Only the initial policy could still be the original grant.
			version = 1
		}
		return sqlite.AutomaticRunnerPermitted(ctx, tx, actor.ID, digest, *d.Target, version, now)
	})
}

// ReleaseRunnerDispatch clears only the exact claim acquired by this worker.
func (s *Store) ReleaseRunnerDispatch(ctx context.Context, ref RunnerDispatchRef, claim string) error {
	outbox := sqlite.RunnerOutboxRef(ref)
	_, err := commandTx(ctx, s.db, ref.RequestID, func(tx *sql.Tx) (bool, error) {
		return true, sqlite.ReleaseRunnerOutbox(ctx, tx, outbox, claim)
	})
	var uncertain *Fault
	if !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" || ctx.Err() != nil {
		return err
	}
	stillHeld, readErr := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (bool, error) {
		return sqlite.HasRunnerOutboxClaim(ctx, tx, outbox, claim)
	})
	if readErr != nil || stillHeld {
		return uncertain
	}
	return nil
}

// ObserveRunnerDispatch records verified reconciliation under the worker's exact outbox claim.
func (s *Store) ObserveRunnerDispatch(ctx context.Context, ref RunnerDispatchRef, claim string, observed DispatchUpdate) (Dispatch, error) {
	progressMarker := ""
	if observed.Status == "unresolved" || observed.Status == "running" {
		progressMarker = randomID("")
	} else if (Dispatch{Status: observed.Status}).Terminal() {
		// A settled dispatch no longer has an outbox claim. Its original
		// response can be replayed without taking the SQLite writer slot.
		terminal, err := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (Dispatch, error) {
			d, err := controlDispatch(ctx, tx, ref.Project, ref.RequestID)
			if err != nil || !d.Terminal() {
				return Dispatch{}, err
			}
			replay, _, err := readRunnerTerminalReceipt(ctx, tx, ref, d, observed)
			return replay, err
		})
		if err != nil || terminal.TaskID != "" {
			return terminal, err
		}
	}
	result, err := commandTx(ctx, s.db, ref.RequestID, func(tx *sql.Tx) (Dispatch, error) {
		d, err := controlDispatch(ctx, tx, ref.Project, ref.RequestID)
		if err != nil {
			return d.Dispatch, err
		}
		if d.Terminal() {
			replay, _, err := readRunnerTerminalReceipt(ctx, tx, ref, d, observed)
			return replay, err
		}
		now := s.now().UnixMilli()
		current, err := sqlite.RunnerOutboxClaimCurrent(ctx, tx, sqlite.RunnerOutboxRef(ref), claim, now)
		if err != nil {
			return Dispatch{}, err
		}
		if !current {
			return Dispatch{}, fault("LEASE_LOST", "Another worker owns the Runner outbox entry.")
		}
		if progressMarker != "" {
			return s.recordRunnerOutboxProgress(ctx, tx, ref, d, observed, now, progressMarker)
		}
		in := DispatchControlInput{Project: ref.Project, RequestID: ref.RequestID}
		err = recordDispatchObservation(ctx, tx, Actor{ID: "system"}, &d, in, observed, now, false)
		return d.Dispatch, err
	})
	return s.reconcileRunnerObservation(ctx, ref, observed, progressMarker, result, err)
}

// reconcileRunnerObservation only accepts proof from a fresh snapshot after an uncertain commit.
func (s *Store) reconcileRunnerObservation(ctx context.Context, ref RunnerDispatchRef, observed DispatchUpdate, progressMarker string,
	result Dispatch, err error,
) (Dispatch, error) {
	var uncertain *Fault
	if !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" || ctx.Err() != nil {
		return result, err
	}
	result, readErr := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (Dispatch, error) {
		d, readErr := controlDispatch(ctx, tx, ref.Project, ref.RequestID)
		if readErr != nil {
			return Dispatch{}, uncertain
		}
		if progressMarker != "" {
			if d.Status != observed.Status || d.RunID != observed.RunID {
				return Dispatch{}, uncertain
			}
			found, err := sqlite.HasRunnerOutboxProgress(ctx, tx, sqlite.RunnerOutboxRef(ref), progressMarker)
			if err != nil || !found {
				return Dispatch{}, uncertain
			}
			return d.Dispatch, nil
		}
		if !d.Terminal() {
			return Dispatch{}, uncertain
		}
		replay, found, readErr := readRunnerTerminalReceipt(ctx, tx, ref, d, observed)
		if !found {
			return Dispatch{}, uncertain
		}
		return replay, readErr
	})
	if readErr != nil && PublicFault(readErr).Code != "CONFLICT" {
		return Dispatch{}, uncertain
	}
	return result, readErr
}

// recordRunnerOutboxProgress writes the run state, eligible lease renewal, and marker atomically.
func (s *Store) recordRunnerOutboxProgress(ctx context.Context, tx *sql.Tx, ref RunnerDispatchRef, d storedDispatch,
	observed DispatchUpdate, now int64, progressMarker string,
) (Dispatch, error) {
	if observed.Status == "unresolved" {
		if observed.RunID != "" {
			return Dispatch{}, fault("CONFLICT", "An unresolved observation cannot identify a Runner run.")
		}
		if d.RunID != "" {
			return d.Dispatch, nil
		}
		if d.Status != "unresolved" {
			if err := event(ctx, tx, ref.Project, d.TaskID, d.AgentID, "dispatch_unresolved", "doing", now); err != nil {
				return Dispatch{}, err
			}
			if err := sqlite.UpdateRunnerStatus(ctx, tx, sqlite.RunnerOutboxRef(ref), "unresolved", "", ""); err != nil {
				return Dispatch{}, err
			}
			d.Status = "unresolved"
		}
	} else {
		in := DispatchControlInput{Project: ref.Project, RequestID: ref.RequestID}
		if err := recordDispatchObservation(ctx, tx, Actor{ID: "system"}, &d, in, observed, now, false); err != nil {
			return Dispatch{}, err
		}
		current, active, err := sqlite.ReadRunnerObservationAuthority(ctx, tx, ref.Project, d.RunnerDispatchRecord, now)
		if err != nil {
			return Dispatch{}, err
		}
		if current && active && !d.CancelRequested {
			if err := s.renew(ctx, tx, d.TaskID, d.AgentID, now, PresenceInput{}); err != nil {
				return Dispatch{}, err
			}
		}
	}
	return d.Dispatch, sqlite.SaveRunnerOutboxProgress(ctx, tx, sqlite.RunnerOutboxRef(ref), progressMarker)
}

func saveRunnerTerminalReceipt(ctx context.Context, tx *sql.Tx, ref RunnerDispatchRef, d Dispatch, observed DispatchUpdate) error {
	body, err := json.Marshal(d)
	if err != nil {
		return err
	}
	return sqlite.Receipts(tx).Save(ctx, storage.RunnerTerminalReceiptKey(ref.Project, ref.RequestID), storage.Receipt{
		Fingerprint: hash(dispatchEvidence(observed)), Body: body,
	})
}

func readRunnerTerminalReceipt(ctx context.Context, tx *sql.Tx, ref RunnerDispatchRef, d storedDispatch, observed DispatchUpdate) (Dispatch, bool, error) {
	prior, found, err := sqlite.Receipts(tx).Find(ctx, storage.RunnerTerminalReceiptKey(ref.Project, ref.RequestID))
	if err != nil {
		return Dispatch{}, false, err
	}
	if d.Status != observed.Status || d.RunID != observed.RunID || (found && prior.Fingerprint != hash(dispatchEvidence(observed))) {
		return Dispatch{}, found, fault("CONFLICT", "This Runner dispatch is closed with a different result.")
	}
	if !found {
		return d.Dispatch, false, nil
	}
	original, err := storage.RestoreRunnerTerminalReceipt(d.Dispatch, prior)
	return original, true, err
}
