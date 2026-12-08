// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) BeginRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, platform string, cancel bool) (storage.Dispatch, error) {
	return s.beginRunnerControlOn(ctx, s.pool, ref, credential, platform, cancel, storage.RunnerControlCommand{}, ref.RequestID)
}

func (s *Schema) RequestRunnerCancellationWithReceipt(ctx context.Context, tenant, credential, platform string, in storage.RunnerControlCommand) (storage.Dispatch, error) {
	if err := in.ValidateCancellationReceiptID(); err != nil {
		return storage.Dispatch{}, err
	}
	return s.beginRunnerControlOn(ctx, s.pool, in.Ref(tenant), credential, platform, true, in, in.ControlRequestID)
}

func (s *Schema) beginRunnerControlOn(ctx context.Context, writer transactionStarter, ref storage.RunnerDispatchRef, credential, platform string, cancel bool,
	in storage.RunnerControlCommand, request string,
) (storage.Dispatch, error) {
	var out storage.Dispatch
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		owner, now, err := lockReviewActor(ctx, tx, ref.ProjectKey, credential, true)
		if err != nil {
			return err
		}
		out, err = in.Record(ctx, commandReceipts{tx: tx, tenant: ref.Tenant}, func() (storage.Dispatch, error) {
			d, err := loadControlledRunnerDispatch(ctx, tx, ref)
			if err != nil {
				return d.Dispatch, err
			}
			if d.Target == nil || d.Target.BaseURL != platform {
				return d.Dispatch, claimFault("CONFLICT", "The saved dispatch binding does not match the configured platform.")
			}
			if !cancel || d.Terminal() || d.CancelRequested {
				return d.Dispatch, nil
			}
			if _, err := tx.Exec(ctx, `UPDATE mantis.runner_dispatches SET cancel_requested=true
				WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3`, ref.Tenant, ref.Project, ref.RequestID); err != nil {
				return d.Dispatch, err
			}
			d.CancelRequested = true
			_, err = appendTaskEvent(ctx, tx, ref.ProjectKey, d.TaskID, owner.id, "dispatch_cancel_requested", d.Status, now)
			return d.Dispatch, err
		})
		return err
	})
	return s.recoverRunnerControl(ctx, ref, credential, in, request, out, err)
}

func (s *Schema) ReadRunnerControlReceipt(ctx context.Context, tenant, credential string, in storage.RunnerControlCommand) (storage.Dispatch, bool, error) {
	key := in.Ref(tenant).ProjectKey
	var out storage.Dispatch
	var found bool
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		// Authorize against the current grant without taking the project write lock.
		_, expires, err := lockReviewAuthority(ctx, tx, key, credential, true)
		if err != nil {
			return err
		}
		if err := checkTaskReceiptCredential(ctx, tx, expires); err != nil {
			return err
		}
		out, found, err = in.ReadReceipt(ctx, commandReceipts{tx: tx, tenant: tenant})
		return err
	})
	return out, found, err
}

func (s *Schema) ApplySettledRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, action string, verified storage.Dispatch) (storage.Dispatch, error) {
	return s.ApplySettledRunnerControlWithReceipt(ctx, ref.Tenant, credential,
		storage.RunnerControlCommand{Project: ref.Project, RequestID: ref.RequestID, Action: action}, verified)
}

func (s *Schema) ApplySettledRunnerControlWithReceipt(ctx context.Context, tenant, credential string, in storage.RunnerControlCommand, verified storage.Dispatch) (storage.Dispatch, error) {
	return s.applySettledRunnerControlOn(ctx, s.pool, tenant, credential, in, verified)
}

func (s *Schema) applySettledRunnerControlOn(ctx context.Context, writer transactionStarter, tenant, credential string, in storage.RunnerControlCommand, verified storage.Dispatch) (storage.Dispatch, error) {
	ref := in.Ref(tenant)
	var out storage.Dispatch
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		owner, now, err := lockReviewActor(ctx, tx, ref.ProjectKey, credential, true)
		if err != nil {
			return err
		}
		out, err = in.Record(ctx, commandReceipts{tx: tx, tenant: tenant}, func() (storage.Dispatch, error) {
			return applySettledRunnerControl(ctx, tx, ref, in.Action, verified, owner.id, now)
		})
		return err
	})
	request := in.ControlRequestID
	if request == "" {
		request = ref.RequestID
	}
	return s.recoverRunnerControl(ctx, ref, credential, in, request, out, err)
}

func (s *Schema) recoverRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential string, in storage.RunnerControlCommand,
	request string, out storage.Dispatch, err error,
) (storage.Dispatch, error) {
	if in.ControlRequestID == "" {
		return out, keyedCommandError(request, err)
	}
	return recoverProjectOwnerCommand(ctx, s, ref.ProjectKey, credential, in.ControlRequestID, out, err, func(tx pgx.Tx) (storage.Dispatch, error) {
		result, found, err := in.ReadReceipt(ctx, commandReceipts{tx: tx, tenant: ref.Tenant})
		if err == nil && !found {
			return storage.Dispatch{}, errUnknownTaskCommit
		}
		return result, err
	})
}

func applySettledRunnerControl(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef, action string,
	verified storage.Dispatch, owner string, now time.Time,
) (storage.Dispatch, error) {
	d, err := loadControlledRunnerDispatch(ctx, tx, ref)
	if err != nil {
		return d.Dispatch, err
	}
	if !d.Terminal() || d.Key != verified.Key || d.RunID != verified.RunID || d.Status != verified.Status ||
		d.TaskID != verified.TaskID || d.Attempt != verified.Attempt {
		return d.Dispatch, claimFault("CONFLICT", "The verified result no longer matches the saved dispatch.")
	}
	switch action {
	case "release":
		if d.ReleasePending {
			if err := releaseSettledRunnerOccupancy(ctx, tx, ref, d, owner, now); err != nil {
				return d.Dispatch, err
			}
			d.ReleasePending = false
		}
		return d.Dispatch, nil
	case "retry":
		return d.Dispatch, requeueSettledRunnerTask(ctx, tx, ref, d, owner, now)
	default:
		return d.Dispatch, claimFault("VALIDATION", "A release or retry action is required.")
	}
}

func loadControlledRunnerDispatch(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef) (runtimeRunnerDispatch, error) {
	d, err := loadRunnerDispatch(ctx, tx, ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, claimFault("NOT_FOUND", "Runner dispatch not found in this project.")
	}
	if err == nil && !d.KeyedCreation() {
		err = claimFault("CONFLICT", "The dispatch has no verifiable keyed platform association.")
	}
	return d, err
}

func releaseSettledRunnerOccupancy(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef, d runtimeRunnerDispatch, owner string, now time.Time) error {
	updated, err := tx.Exec(ctx, `UPDATE mantis.tasks SET status='blocked',version=version+1,holder_id=NULL,claim_digest=NULL,lease_until=NULL
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3 AND status='doing' AND attempt=$4 AND lease_generation=$5 AND holder_id=$6`,
		ref.Tenant, ref.Project, d.TaskID, d.Attempt, d.generation, d.agent)
	if err != nil {
		return err
	}
	if updated.RowsAffected() != 1 {
		return claimFault("CONFLICT", "The task has advanced beyond this dispatch attempt.")
	}
	removed, err := tx.Exec(ctx, `DELETE FROM mantis.task_dispatch_occupancy WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND attempt=$4`,
		ref.Tenant, ref.Project, d.TaskID, d.Attempt)
	if err != nil {
		return err
	}
	if removed.RowsAffected() != 1 {
		return claimFault("CONFLICT", "The original dispatch occupancy is missing.")
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.runner_dispatches SET release_pending=false
		WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3`, ref.Tenant, ref.Project, ref.RequestID); err != nil {
		return err
	}
	_, err = appendTaskEvent(ctx, tx, ref.ProjectKey, d.TaskID, owner, "dispatch_occupancy_released", "blocked", now)
	return err
}

func requeueSettledRunnerTask(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef, d runtimeRunnerDispatch, owner string, now time.Time) error {
	if d.ReleasePending || (d.Status != "failed" && d.Status != "cancelled") {
		return claimFault("CONFLICT", "Retry requires verified failed or cancelled execution and released occupancy.")
	}
	var status string
	err := tx.QueryRow(ctx, `SELECT t.status FROM mantis.tasks t WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.id=$3
		AND t.attempt=$4 AND (t.lease_generation=$5 OR $6) AND `+noOccupation,
		ref.Tenant, ref.Project, d.TaskID, d.Attempt, d.generation, d.sqliteCutover).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && status != "blocked" && status != "todo") {
		return claimFault("CONFLICT", "The task has advanced beyond this dispatch attempt or remains occupied.")
	}
	if err != nil || status == "todo" {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.tasks SET status='todo',version=version+1 WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
		ref.Tenant, ref.Project, d.TaskID); err != nil {
		return err
	}
	_, err = appendTaskEvent(ctx, tx, ref.ProjectKey, d.TaskID, owner, "dispatch_retry_enabled", "todo", now)
	return err
}
