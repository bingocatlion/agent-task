// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"

	"mantis.local/mantis/hub/storage"
)

// BeginRunnerControl records cancellation intent before any upstream action.
func (s *Store) BeginRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, platform string, cancel bool) (storage.Dispatch, error) {
	return s.beginRunnerControl(ctx, ref, credential, platform, cancel, storage.RunnerControlCommand{})
}

func (s *Store) RequestRunnerCancellationWithReceipt(ctx context.Context, tenant, credential, platform string, in storage.RunnerControlCommand) (storage.Dispatch, error) {
	if err := in.ValidateCancellationReceiptID(); err != nil {
		return storage.Dispatch{}, err
	}
	return s.beginRunnerControl(ctx, in.Ref(tenant), credential, platform, true, in)
}

func (s *Store) beginRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, platform string, cancel bool,
	in storage.RunnerControlCommand,
) (storage.Dispatch, error) {
	var empty storage.Dispatch
	if !validRunnerRef(ref) || !validRunnerEndpoint(platform) {
		return empty, fault("VALIDATION", "Supply a valid Runner dispatch and platform.")
	}
	apply := func(ctx context.Context) (storage.Dispatch, error) {
		owner, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if !cancel {
			row, err := s.requireRunnerControlTarget(ctx, ref, platform)
			return row.Value, err
		}
		return in.Record(ctx, credentialReceipts{s, ref.Tenant}, func() (storage.Dispatch, error) {
			row, err := s.requireRunnerControlTarget(ctx, ref, platform)
			if err != nil {
				return empty, err
			}
			if row.Value.Terminal() || row.Value.CancelRequested {
				return row.Value, nil
			}
			row.Value.CancelRequested = true
			if err := s.saveRunnerDispatch(ctx, row); err != nil {
				return empty, err
			}
			return row.Value, s.appendLeaseEvent(ctx, &project, row.Value.TaskID, owner.ID, "dispatch_cancel_requested", row.Value.Status)
		})
	}
	if !cancel {
		return runReceiptSnapshot(ctx, s.db.Client(), apply)
	}
	return s.runRunnerControlMutation(ctx, ref, in.ControlRequestID, apply)
}

func (s *Store) requireRunnerControlTarget(ctx context.Context, ref storage.RunnerDispatchRef, platform string) (runnerDispatch, error) {
	row, err := s.requireRunnerDispatch(ctx, runnerRefID(ref))
	if err != nil {
		return runnerDispatch{}, err
	}
	if row.Value.Target.BaseURL != platform {
		return runnerDispatch{}, fault("CONFLICT", "The saved dispatch binding does not match the configured platform.")
	}
	return row, nil
}

func (s *Store) runRunnerControlMutation(ctx context.Context, ref storage.RunnerDispatchRef, requestID string,
	apply func(context.Context) (storage.Dispatch, error),
) (storage.Dispatch, error) {
	scope := keyForProject(ref.ProjectKey)
	if requestID == "" {
		return runTenantMutation(ctx, s, scope, ref.RequestID, apply)
	}
	return runTenantMutationWithContendedReceipt(ctx, s, scope, requestID, func(ctx context.Context, _ bool) (storage.Dispatch, error) {
		return apply(ctx)
	})
}

func (s *Store) ReadRunnerControlReceipt(ctx context.Context, tenant, credential string, in storage.RunnerControlCommand) (storage.Dispatch, bool, error) {
	key := in.Ref(tenant).ProjectKey
	if !validProjectKey(key) {
		return storage.Dispatch{}, false, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	type replay struct {
		out   storage.Dispatch
		found bool
	}
	response, err := runReceiptSnapshot(ctx, s.db.Client(), func(ctx context.Context) (replay, error) {
		actor, _, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return replay{}, err
		}
		if !actor.Owner {
			return replay{}, fault("FORBIDDEN", "Owner access is required.")
		}
		out, found, err := in.ReadReceipt(ctx, credentialReceipts{s, tenant})
		if errors.Is(err, errMutationReceiptUnconfirmed) {
			// This preflight can legitimately precede the first control write.
			return replay{}, nil
		}
		return replay{out: out, found: found}, err
	})
	return response.out, response.found, err
}

// ApplySettledRunnerControl only releases or retries the exact verified execution.
func (s *Store) ApplySettledRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, action string, verified storage.Dispatch) (storage.Dispatch, error) {
	return s.ApplySettledRunnerControlWithReceipt(ctx, ref.Tenant, credential,
		storage.RunnerControlCommand{Project: ref.Project, RequestID: ref.RequestID, Action: action}, verified)
}

func (s *Store) ApplySettledRunnerControlWithReceipt(ctx context.Context, tenant, credential string, in storage.RunnerControlCommand, verified storage.Dispatch) (storage.Dispatch, error) {
	ref, action := in.Ref(tenant), in.Action
	var empty storage.Dispatch
	if !validRunnerRef(ref) || (action != "release" && action != "retry") {
		return empty, fault("VALIDATION", "Supply a valid dispatch and release or retry action.")
	}
	return s.runRunnerControlMutation(ctx, ref, in.ControlRequestID, func(ctx context.Context) (storage.Dispatch, error) {
		owner, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, credentialReceipts{s, tenant}, func() (storage.Dispatch, error) {
			row, err := s.requireRunnerDispatch(ctx, runnerRefID(ref))
			if err != nil {
				return empty, err
			}
			d := row.Value
			if !d.Terminal() || d.Key != verified.Key || d.RunID != verified.RunID || d.Status != verified.Status ||
				d.TaskID != verified.TaskID || d.Attempt != verified.Attempt {
				return empty, fault("CONFLICT", "The verified result no longer matches the saved dispatch.")
			}
			if action == "release" && !d.ReleasePending {
				return d, nil
			}
			task, err := s.readClaimTask(ctx, project.ID, d.TaskID)
			if err != nil {
				return empty, err
			}
			if action == "release" {
				return s.releaseSettledRunnerTask(ctx, &project, task, row, owner.ID)
			}
			return d, s.retrySettledRunnerTask(ctx, &project, task, row, owner.ID)
		})
	})
}

func (s *Store) releaseSettledRunnerTask(ctx context.Context, project *projectState, task taskDocument, row runnerDispatch, owner string) (storage.Dispatch, error) {
	if !row.ownsTask(task) {
		return storage.Dispatch{}, fault("CONFLICT", "The task has advanced beyond this dispatch attempt.")
	}
	if task.Value.Version == math.MaxInt64 {
		return storage.Dispatch{}, errors.New("MongoDB task version is exhausted")
	}
	clearRunnerLease(&task)
	task.Value.Status = "blocked"
	task.RunnerRetry = row.Value.Status == "failed" || row.Value.Status == "cancelled"
	if err := s.writeLeaseTask(ctx, task); err != nil {
		return storage.Dispatch{}, err
	}
	row.Value.ReleasePending = false
	if err := s.saveRunnerDispatch(ctx, row); err != nil {
		return storage.Dispatch{}, err
	}
	return row.Value, s.appendLeaseEvent(ctx, project, row.Value.TaskID, owner, "dispatch_occupancy_released", task.Value.Status)
}

func (s *Store) retrySettledRunnerTask(ctx context.Context, project *projectState, task taskDocument, row runnerDispatch, owner string) error {
	d := row.Value
	if d.ReleasePending || (d.Status != "failed" && d.Status != "cancelled") {
		return fault("CONFLICT", "Retry requires verified failed or cancelled execution and released occupancy.")
	}
	if task.Runner != nil || task.Value.Attempt != int64(d.Attempt) || task.Value.Generation != row.Generation ||
		(task.Value.Status != "todo" && task.Value.Status != "blocked") {
		return fault("CONFLICT", "The task has advanced beyond this dispatch attempt or remains occupied.")
	}
	if task.Value.Status == "todo" {
		return nil
	}
	task.Value.Status, task.RunnerRetry = "todo", false
	return s.publishTaskEdit(ctx, project, &task, owner, "dispatch_retry_enabled")
}
