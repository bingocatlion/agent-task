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
	var empty storage.Dispatch
	if !validRunnerRef(ref) || !validRunnerEndpoint(platform) {
		return empty, fault("VALIDATION", "Supply a valid Runner dispatch and platform.")
	}
	return runTenantMutation(ctx, s, keyForProject(ref.ProjectKey), ref.RequestID, func(ctx context.Context) (storage.Dispatch, error) {
		owner, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		row, err := s.requireRunnerDispatch(ctx, runnerRefID(ref))
		if err != nil {
			return empty, err
		}
		if row.Value.Target.BaseURL != platform {
			return empty, fault("CONFLICT", "The saved dispatch binding does not match the configured platform.")
		}
		if !cancel || row.Value.Terminal() || row.Value.CancelRequested {
			return row.Value, nil
		}
		row.Value.CancelRequested = true
		if err := s.saveRunnerDispatch(ctx, row); err != nil {
			return empty, err
		}
		return row.Value, s.appendLeaseEvent(ctx, &project, row.Value.TaskID, owner.ID, "dispatch_cancel_requested", row.Value.Status)
	})
}

// ApplySettledRunnerControl only releases or retries the exact verified execution.
func (s *Store) ApplySettledRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, action string, verified storage.Dispatch) (storage.Dispatch, error) {
	var empty storage.Dispatch
	if !validRunnerRef(ref) || (action != "release" && action != "retry") {
		return empty, fault("VALIDATION", "Supply a valid dispatch and release or retry action.")
	}
	return runTenantMutation(ctx, s, keyForProject(ref.ProjectKey), ref.RequestID, func(ctx context.Context) (storage.Dispatch, error) {
		owner, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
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
