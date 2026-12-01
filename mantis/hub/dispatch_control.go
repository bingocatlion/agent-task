// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// DispatchControlInput identifies an existing dispatch. The execution server,
// rather than the caller, supplies the run identity and its observed outcome.
type DispatchControlInput struct {
	Project   string `json:"project"`
	RequestID string `json:"request_id"`
	Action    string `json:"action"`
}

func (d Dispatch) Terminal() bool {
	return d.Status == "succeeded" || d.Status == "failed" || d.Status == "cancelled"
}

// BeginDispatchControl records cancellation intent before any platform write.
func (s *Store) BeginDispatchControl(ctx context.Context, owner Actor, in DispatchControlInput) (Dispatch, error) {
	if err := validateDispatchControl(owner, in); err != nil {
		return Dispatch{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (Dispatch, error) {
		d, err := controlDispatch(ctx, tx, in.Project, in.RequestID)
		if err != nil || d.Terminal() || d.CancelRequested || in.Action != "cancel" {
			return d.Dispatch, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE dispatches SET cancel_requested=1 WHERE project=? AND request_id=?`, in.Project, in.RequestID); err != nil {
			return d.Dispatch, err
		}
		d.CancelRequested = true
		return d.Dispatch, event(ctx, tx, in.Project, d.TaskID, owner.ID, "dispatch_cancel_requested", d.Status, s.now().UnixMilli())
	})
}

// ApplyDispatchObservation persists server-verified execution evidence. A
// late observation never submits the task for review under expired authority.
func (s *Store) ApplyDispatchObservation(ctx context.Context, owner Actor, in DispatchControlInput, observed DispatchUpdate) (Dispatch, error) {
	if err := validateDispatchControl(owner, in); err != nil {
		return Dispatch{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (Dispatch, error) {
		d, err := controlDispatch(ctx, tx, in.Project, in.RequestID)
		if err != nil {
			return Dispatch{}, err
		}
		now := s.now().UnixMilli()
		if !d.Terminal() {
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
	return inTx(ctx, s.db, func(tx *sql.Tx) (Dispatch, error) {
		d, err := controlDispatch(ctx, tx, in.Project, in.RequestID)
		if err != nil {
			return Dispatch{}, err
		}
		if d.agent != actor.ID || d.RunID != in.RunID {
			return Dispatch{}, fault("CONFLICT", "The observed run does not belong to this dispatch Agent.")
		}
		if d.Terminal() {
			return d.Dispatch, nil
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
	return inTx(ctx, s.db, func(tx *sql.Tx) (Dispatch, error) {
		d, err := controlDispatch(ctx, tx, in.Project, in.RequestID)
		if err != nil {
			return Dispatch{}, err
		}
		if (d.Status != "failed" && d.Status != "cancelled") || d.ReleasePending ||
			d.Key != verified.Key || d.RunID != verified.RunID || d.Status != verified.Status {
			return Dispatch{}, fault("CONFLICT", "Retry requires verified failed or cancelled execution and released occupancy.")
		}
		var status string
		var attempt int
		if err := tx.QueryRowContext(ctx, `SELECT status,attempt FROM tasks WHERE id=?`, d.TaskID).Scan(&status, &attempt); err != nil {
			return Dispatch{}, err
		}
		if attempt != d.Attempt || (status != "blocked" && status != "todo") {
			return Dispatch{}, fault("CONFLICT", "The task has advanced beyond this dispatch attempt.")
		}
		if status == "todo" {
			return d.Dispatch, nil
		}
		if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status='todo' WHERE id=?`, d.TaskID); err != nil {
			return Dispatch{}, err
		}
		return d.Dispatch, event(ctx, tx, in.Project, d.TaskID, owner.ID, "dispatch_retry_enabled", "todo", s.now().UnixMilli())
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
	return nil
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
		var current, active bool
		err := tx.QueryRowContext(ctx, `SELECT status='doing' AND attempt=? AND coalesce(claimed_by,'')=?,
			coalesce(lease_until>?,0) AND EXISTS(SELECT 1 FROM agents WHERE id=? AND revoked IS NULL AND expires>?)
			FROM tasks WHERE id=?`, d.Attempt, d.agent, now, d.agent, now, d.TaskID).Scan(&current, &active)
		if err != nil {
			return err
		}
		observed.Project = in.Project
		if current && active && !authorityLost {
			if err := finishDispatch(ctx, tx, Actor{ID: d.agent}, d.Dispatch, observed, now); err != nil {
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
	_, err := tx.ExecContext(ctx, `UPDATE dispatches SET status=?,run_id=?,release_pending=? WHERE project=? AND request_id=?`,
		d.Status, d.RunID, d.ReleasePending, in.Project, in.RequestID)
	return err
}

func releaseDispatchOccupancy(ctx context.Context, tx *sql.Tx, owner Actor, d *storedDispatch, in DispatchControlInput, now int64) error {
	result, err := tx.ExecContext(ctx, `UPDATE tasks SET status='blocked',claimed_by=NULL,claim_token=NULL,lease_until=NULL
		WHERE id=? AND status='doing' AND attempt=? AND claimed_by=?`, d.TaskID, d.Attempt, d.agent)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed == 1 {
		if err := event(ctx, tx, in.Project, d.TaskID, owner.ID, "dispatch_occupancy_released", "blocked", now); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE dispatches SET release_pending=0 WHERE project=? AND request_id=?`, in.Project, in.RequestID)
	d.ReleasePending = false
	return err
}

func recordDispatchRevocation(ctx context.Context, tx *sql.Tx, owner, agent string, now int64) error {
	const pending = `agent_id=? AND dispatch_key GLOB '` + keyedDispatchPrefix + `*'
		AND status IN ('submitting','running','unresolved') AND cancel_requested=0`
	if _, err := tx.ExecContext(ctx, `INSERT INTO events(project,task_id,actor,kind,status,created)
		SELECT project,task_id,?,'dispatch_authority_revoked',status,? FROM dispatches WHERE `+pending, owner, now, agent); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE dispatches SET cancel_requested=1 WHERE `+pending, agent)
	return err
}
