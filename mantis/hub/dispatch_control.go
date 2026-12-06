// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// DispatchControlInput identifies an existing dispatch. The execution server,
// rather than the caller, supplies the run identity and its observed outcome.
type DispatchControlInput = storage.RunnerControlCommand

// BeginDispatchControl records cancellation intent before any platform write.
func (s *Store) BeginDispatchControl(ctx context.Context, owner Actor, in DispatchControlInput) (Dispatch, error) {
	if err := validateDispatchControl(owner, in); err != nil {
		return Dispatch{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (Dispatch, error) {
		return s.beginDispatchControl(ctx, tx, owner, in, "")
	})
}

func (s *Store) RequestRunnerCancellationWithReceipt(ctx context.Context, owner Actor, platform string, in DispatchControlInput) (Dispatch, error) {
	if err := validateDispatchControl(owner, in); err != nil {
		return Dispatch{}, err
	}
	if err := in.ValidateCancellationReceiptID(); err != nil {
		return Dispatch{}, err
	}
	return runKeyedReceiptCommand(ctx, s, owner, in.ControlRequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (Dispatch, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, owner, in.Project); err != nil {
			return Dispatch{}, err
		}
		return in.Record(ctx, receipts, func() (Dispatch, error) {
			return s.beginDispatchControl(ctx, tx, owner, in, platform)
		})
	})
}

func (s *Store) beginDispatchControl(ctx context.Context, tx *sql.Tx, owner Actor, in DispatchControlInput, platform string) (Dispatch, error) {
	d, err := controlDispatch(ctx, tx, in.Project, in.RequestID)
	if err != nil {
		return d.Dispatch, err
	}
	if platform != "" && (d.Target == nil || d.Target.BaseURL != platform) {
		return Dispatch{}, fault("CONFLICT", "The saved dispatch binding does not match the configured platform.")
	}
	if d.Terminal() || d.CancelRequested || in.Action != "cancel" {
		return d.Dispatch, nil
	}
	if err := sqlite.RequestRunnerCancellation(ctx, tx, in.Project, in.RequestID); err != nil {
		return d.Dispatch, err
	}
	d.CancelRequested = true
	return d.Dispatch, event(ctx, tx, in.Project, d.TaskID, owner.ID, "dispatch_cancel_requested", d.Status, s.now().UnixMilli())
}

// ReadRunnerControlReceipt rechecks Owner access before replaying the original response.
func (s *Store) ReadRunnerControlReceipt(ctx context.Context, owner Actor, in DispatchControlInput) (Dispatch, bool, error) {
	if err := validateDispatchControl(owner, in); err != nil || in.ControlRequestID == "" {
		return Dispatch{}, false, err
	}
	type replay struct {
		out   Dispatch
		found bool
	}
	response, err := authorizedRead(ctx, s, owner, func(tx *sql.Tx) (replay, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, owner, in.Project); err != nil {
			return replay{}, err
		}
		out, found, err := in.ReadReceipt(ctx, sqlite.Receipts(tx))
		return replay{out: out, found: found}, err
	})
	return response.out, response.found, err
}

// ApplyDispatchObservation persists server-verified execution evidence. A
// late observation never submits the task for review under expired authority.
func (s *Store) ApplyDispatchObservation(ctx context.Context, owner Actor, in DispatchControlInput, observed DispatchUpdate) (Dispatch, error) {
	if err := validateDispatchControl(owner, in); err != nil {
		return Dispatch{}, err
	}
	return runKeyedReceiptCommand(ctx, s, owner, in.ControlRequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (Dispatch, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, owner, in.Project); err != nil {
			return Dispatch{}, err
		}
		return in.Record(ctx, receipts, func() (Dispatch, error) {
			d, err := controlDispatch(ctx, tx, in.Project, in.RequestID)
			if err != nil {
				return Dispatch{}, err
			}
			now := s.now().UnixMilli()
			if !d.Terminal() {
				if in.ControlRequestID != "" {
					return Dispatch{}, fault("CONFLICT", "Release requires a settled dispatch.")
				}
				if err := recordDispatchObservation(ctx, tx, owner, &d, in, observed, now, false); err != nil {
					return Dispatch{}, err
				}
			}
			if in.Action == "release" && d.ReleasePending {
				if err := releaseDispatchOccupancy(ctx, tx, owner, &d, in, now); err != nil {
					return Dispatch{}, err
				}
			}
			return d.Dispatch, nil
		})
	})
}

// ApplyVerifiedDispatchResult accepts a confirmed terminal response from the
// managed dispatcher. It is not used by the raw status-update endpoint.
func (s *Store) ApplyVerifiedDispatchResult(ctx context.Context, actor Actor, in DispatchUpdate) (Dispatch, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return Dispatch{}, err
	}
	if !validID(in.RunID) || !validID(in.RequestID) || !(Dispatch{Status: in.Status}).Terminal() || len(in.Result) > MaxDispatchResult {
		return Dispatch{}, fault("VALIDATION", "A verified terminal run result is required.")
	}
	ref := RunnerDispatchRef{Project: in.Project, RequestID: in.RequestID}
	result, err := commandTx(ctx, s.db, ref.RequestID, func(tx *sql.Tx) (Dispatch, error) {
		d, err := controlDispatch(ctx, tx, in.Project, in.RequestID)
		if err != nil {
			return Dispatch{}, err
		}
		if d.AgentID != actor.ID || d.RunID != in.RunID {
			return Dispatch{}, fault("CONFLICT", "The observed run does not belong to this dispatch Agent.")
		}
		if d.Terminal() {
			// A late callback can observe a different final state after cancellation.
			// Keep the settled outcome and fence the new task attempt.
			if d.Status != in.Status {
				return d.Dispatch, nil
			}
			replayed, _, err := readRunnerTerminalReceipt(ctx, tx, ref, d, in)
			return replayed, err
		}
		now := s.now().UnixMilli()
		auth := requireActive(ctx, tx, actor, now)
		if auth != nil && PublicFault(auth).Code != "UNAUTHORIZED" {
			return Dispatch{}, auth
		}
		control := DispatchControlInput{Project: in.Project, RequestID: in.RequestID}
		if err := recordDispatchObservation(ctx, tx, actor, &d, control, in, now, auth != nil); err != nil {
			return Dispatch{}, err
		}
		return d.Dispatch, nil
	})
	return s.reconcileRunnerObservation(ctx, ref, in, "", result, err)
}

// RequeueSettledDispatch restores eligibility only for the original blocked
// attempt after the managed service has reconfirmed its platform evidence.
func (s *Store) RequeueSettledDispatch(ctx context.Context, owner Actor, in DispatchControlInput, verified Dispatch) (Dispatch, error) {
	if err := validateDispatchControl(owner, in); err != nil {
		return Dispatch{}, err
	}
	if in.Action != "retry" {
		return Dispatch{}, fault("VALIDATION", "Retry action is required.")
	}
	return runKeyedReceiptCommand(ctx, s, owner, in.ControlRequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (Dispatch, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, owner, in.Project); err != nil {
			return Dispatch{}, err
		}
		return in.Record(ctx, receipts, func() (Dispatch, error) {
			d, err := controlDispatch(ctx, tx, in.Project, in.RequestID)
			if err != nil {
				return Dispatch{}, err
			}
			if (d.Status != "failed" && d.Status != "cancelled") || d.ReleasePending ||
				d.Key != verified.Key || d.RunID != verified.RunID || d.Status != verified.Status {
				return Dispatch{}, fault("CONFLICT", "Retry requires verified failed or cancelled execution and released occupancy.")
			}
			status, attempt, err := sqlite.ReadRunnerTaskState(ctx, tx, d.TaskID)
			if err != nil {
				return Dispatch{}, err
			}
			if attempt != d.Attempt || (status != "blocked" && status != "todo") {
				return Dispatch{}, fault("CONFLICT", "The task has advanced beyond this dispatch attempt.")
			}
			if status == "todo" {
				return d.Dispatch, nil
			}
			if err := sqlite.RequeueRunnerTask(ctx, tx, d.TaskID); err != nil {
				return Dispatch{}, err
			}
			return d.Dispatch, event(ctx, tx, in.Project, d.TaskID, owner.ID, "dispatch_retry_enabled", "todo", s.now().UnixMilli())
		})
	})
}

func validateDispatchControl(owner Actor, in DispatchControlInput) error {
	if err := ownerOnly(owner); err != nil {
		return err
	}
	if err := projectAccess(owner, in.Project); err != nil {
		return err
	}
	if !validID(in.RequestID) || (in.Action != "inspect" && in.Action != "cancel" && in.Action != "release" && in.Action != "retry") {
		return fault("VALIDATION", "A request ID and an inspect, cancel, release, or retry action are required.")
	}
	return in.ValidateReceiptID()
}

func controlDispatch(ctx context.Context, tx *sql.Tx, project, request string) (storedDispatch, error) {
	d, err := getDispatch(ctx, tx, project, request)
	if errors.Is(err, sql.ErrNoRows) {
		return d, fault("NOT_FOUND", "Dispatch not found in this project.")
	}
	if err == nil && !d.KeyedCreation() {
		return d, fault("CONFLICT", "Legacy dispatch has no verifiable keyed platform association.")
	}
	return d, err
}

func recordDispatchObservation(ctx context.Context, tx *sql.Tx, actor Actor, d *storedDispatch, in DispatchControlInput, observed DispatchUpdate, now int64, authorityLost bool) error {
	if (observed.RunID == "" && !(d.CancelRequested && observed.Status == "cancelled")) ||
		(observed.RunID != "" && !validID(observed.RunID)) || (d.RunID != "" && d.RunID != observed.RunID) {
		return fault("CONFLICT", "Platform observation does not match this dispatch.")
	}
	d.RunID, d.Status = observed.RunID, observed.Status
	if !d.Terminal() && d.Status != "running" {
		return fault("VALIDATION", "Platform observation must identify a live or terminal run.")
	}
	if d.Terminal() {
		current, active, err := sqlite.ReadRunnerObservationAuthority(ctx, tx, in.Project, d.RunnerDispatchRecord, now)
		if err != nil {
			return err
		}
		observed.Project = in.Project
		if current && active && !authorityLost {
			if err := finishDispatch(ctx, tx, Actor{ID: d.AgentID}, d.Dispatch, observed, now); err != nil {
				return err
			}
		} else {
			d.ReleasePending = current
			body := fmt.Sprintf("Attempt %d ended without a current submission lease. %s", d.Attempt, dispatchEvidence(observed))
			if err := note(ctx, tx, d.TaskID, actor.ID, "runner_result_stale", body, now); err != nil {
				return err
			}
			if err := event(ctx, tx, in.Project, d.TaskID, actor.ID, "dispatch_stale_result", d.Status, now); err != nil {
				return err
			}
		}
	}
	err := sqlite.UpdateRunnerObservation(ctx, tx, in.Project, in.RequestID, d.Dispatch)
	if err == nil && d.Terminal() {
		err = sqlite.CompleteRunnerOutbox(ctx, tx, in.Project, in.RequestID)
		if err == nil {
			err = saveRunnerTerminalReceipt(ctx, tx, RunnerDispatchRef{Project: in.Project, RequestID: in.RequestID}, d.Dispatch, observed)
		}
	}
	return err
}

func releaseDispatchOccupancy(ctx context.Context, tx *sql.Tx, owner Actor, d *storedDispatch, in DispatchControlInput, now int64) error {
	changed, err := sqlite.ReleaseRunnerTaskOccupancy(ctx, tx, d.RunnerDispatchRecord)
	if err != nil {
		return err
	}
	if changed {
		if err := event(ctx, tx, in.Project, d.TaskID, owner.ID, "dispatch_occupancy_released", "blocked", now); err != nil {
			return err
		}
	}
	err = sqlite.ResolveRunnerRelease(ctx, tx, in.Project, in.RequestID)
	d.ReleasePending = false
	return err
}
