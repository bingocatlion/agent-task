// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RunnerDispatches = (*TenantStore)(nil)

func (s *TenantStore) BeginRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, platform string, cancel bool) (storage.Dispatch, error) {
	return s.beginRunnerControl(ctx, ref, credential, platform, cancel, storage.RunnerControlCommand{})
}

func (s *TenantStore) RequestRunnerCancellationWithReceipt(ctx context.Context, tenant, credential, platform string, in storage.RunnerControlCommand) (storage.Dispatch, error) {
	if err := in.ValidateCancellationReceiptID(); err != nil {
		return storage.Dispatch{}, err
	}
	out, err := s.beginRunnerControl(ctx, in.Ref(tenant), credential, platform, true, in)
	return out, reconcileRequestMutation(in.ControlRequestID, err, "")
}

func (s *TenantStore) beginRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, platform string, cancel bool,
	in storage.RunnerControlCommand,
) (storage.Dispatch, error) {
	var empty storage.Dispatch
	if !validRunnerRef(ref) || !validRunnerEndpoint(platform) {
		return empty, runtimeFault("VALIDATION", "Supply a valid Runner dispatch and platform.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.Dispatch, error) {
		project, err := ownerProject(ctx, tx.snapshot, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, func() (storage.Dispatch, error) {
			row, err := requireRunnerDispatch(ctx, tx.snapshot, ref)
			if err != nil {
				return empty, err
			}
			if row.Value.Target.BaseURL != platform {
				return empty, runtimeFault("CONFLICT", "The saved dispatch belongs to a different execution platform.")
			}
			if !cancel || row.Value.Terminal() || row.Value.CancelRequested {
				return row.Value, nil
			}
			row.Value.CancelRequested = true
			at := tx.snapshot.observedTime()
			if row.WorkClaim == "" && row.WorkUntil.After(at) {
				row.WorkUntil = at
			}
			if err := tx.put(runnerDispatchKey(ref), row); err != nil {
				return empty, err
			}
			return row.Value, tx.runnerEvent(&project, row.Value.TaskID, runtimeOwner, "dispatch_cancel_requested", row.Value.Status, at)
		})
	}
	return runRuntimeKeyedCommand(ctx, s, ref.Tenant, in.ControlRequestID, credentialReceiptKey, plan)
}

func (s *TenantStore) ReadRunnerControlReceipt(ctx context.Context, tenant, credential string, in storage.RunnerControlCommand) (_ storage.Dispatch, _ bool, resultErr error) {
	key := in.Ref(tenant).ProjectKey
	if !validProject(key) {
		return storage.Dispatch{}, false, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	view, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return storage.Dispatch{}, false, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	if _, err := ownerProject(ctx, view, key, credential); err != nil {
		return storage.Dispatch{}, false, err
	}
	return in.ReadReceipt(ctx, credentialReceipts{&runtimeMutation{snapshot: view}})
}

func (s *TenantStore) ApplySettledRunnerControl(ctx context.Context, ref storage.RunnerDispatchRef, credential, action string, verified storage.Dispatch) (storage.Dispatch, error) {
	return s.ApplySettledRunnerControlWithReceipt(ctx, ref.Tenant, credential,
		storage.RunnerControlCommand{Project: ref.Project, RequestID: ref.RequestID, Action: action}, verified)
}

func (s *TenantStore) ApplySettledRunnerControlWithReceipt(ctx context.Context, tenant, credential string, in storage.RunnerControlCommand, verified storage.Dispatch) (storage.Dispatch, error) {
	ref, action := in.Ref(tenant), in.Action
	var empty storage.Dispatch
	if !validRunnerRef(ref) || (action != "release" && action != "retry") {
		return empty, runtimeFault("VALIDATION", "Supply a Runner dispatch and a release or retry action.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.Dispatch, error) {
		project, err := ownerProject(ctx, tx.snapshot, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, func() (storage.Dispatch, error) {
			row, err := requireRunnerDispatch(ctx, tx.snapshot, ref)
			if err != nil {
				return empty, err
			}
			d := row.Value
			if !d.Terminal() || d.Key != verified.Key || d.Status != verified.Status || d.RunID != verified.RunID ||
				d.Attempt != verified.Attempt || d.TaskID != verified.TaskID {
				return empty, runtimeFault("CONFLICT", "The verified result no longer matches the saved dispatch.")
			}
			if action == "release" && !d.ReleasePending {
				return d, nil
			}
			task, err := loadTaskRecord(ctx, tx.snapshot, ref.Project, d.TaskID)
			if err != nil {
				return empty, err
			}
			if action == "release" {
				return tx.releaseSettledRunnerTask(ref, &project, task, row)
			}
			return d, tx.retrySettledRunnerTask(&project, task, row)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, tenant, in.ControlRequestID, credentialReceiptKey, plan)
	if in.ControlRequestID != "" {
		err = reconcileRequestMutation(in.ControlRequestID, err, "")
	}
	return out, err
}

func (tx *runtimeMutation) releaseSettledRunnerTask(ref storage.RunnerDispatchRef, project *runtimeProject, task storage.RuntimeTask,
	row runtimeRunnerDispatch) (storage.Dispatch, error) {
	if !row.ownsTask(ref, task) {
		return storage.Dispatch{}, runtimeFault("CONFLICT", "The task has advanced beyond this Runner attempt.")
	}
	if err := tx.clearRunnerTask(&task, row); err != nil {
		return storage.Dispatch{}, err
	}
	if err := tx.putLeasedTask(task); err != nil {
		return storage.Dispatch{}, err
	}
	row.Value.ReleasePending = false
	if err := tx.put(runnerDispatchKey(ref), row); err != nil {
		return storage.Dispatch{}, err
	}
	return row.Value, tx.runnerEvent(project, task.ID, runtimeOwner, "dispatch_occupancy_released", task.Status, tx.snapshot.observedTime())
}

func (tx *runtimeMutation) retrySettledRunnerTask(project *runtimeProject, task storage.RuntimeTask, row runtimeRunnerDispatch) error {
	d := row.Value
	if d.ReleasePending || (d.Status != "failed" && d.Status != "cancelled") {
		return runtimeFault("CONFLICT", "Retry requires a settled failed or cancelled dispatch with occupancy released.")
	}
	if task.RunnerRequest != "" || task.Attempt != int64(d.Attempt) || task.Generation != row.Generation || (task.Status != "todo" && task.Status != "blocked") {
		return runtimeFault("CONFLICT", "The task has advanced beyond this Runner attempt.")
	}
	if task.Status == "todo" && !task.RunnerRetry {
		return nil
	}
	task.Status, task.RunnerRetry = "todo", false
	return tx.publishTaskEdit(&heldTask{project: *project, row: task, actor: storage.RuntimeActor{ID: runtimeOwner}, at: tx.snapshot.observedTime()}, "dispatch_retry_enabled")
}

func (s *TenantStore) ReadRunnerDispatchLink(ctx context.Context, ref storage.RunnerDispatchRef, credential string) (_ storage.Dispatch, resultErr error) {
	if !validRunnerRef(ref) {
		return storage.Dispatch{}, runtimeFault("VALIDATION", "Supply a valid Runner dispatch.")
	}
	view, _, err := s.projectRead(ctx, ref.ProjectKey, credential)
	if err != nil {
		return storage.Dispatch{}, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	row, err := requireRunnerDispatch(ctx, view, ref)
	return row.Value, err
}

func (s *TenantStore) ResumeRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, credential string) (_ storage.Dispatch, resultErr error) {
	var empty storage.Dispatch
	if !validRunnerRef(ref) {
		return empty, runtimeFault("VALIDATION", "Supply a valid Runner dispatch.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	view, err := s.OpenSnapshot(ctx, ref.Tenant)
	if err != nil {
		return empty, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	actor, expiry, err := worker(ctx, view, ref.Project, credential)
	if err != nil {
		return empty, err
	}
	at, err := leaseTime(ctx, view)
	if err != nil {
		return empty, err
	}
	row, err := requireRunnerDispatch(ctx, view, ref)
	if err != nil {
		return empty, err
	}
	if row.Value.Automatic || row.Agent != actor.ID || row.CredentialKey != credentialKey(credential) {
		return empty, runtimeFault("NOT_FOUND", "Manual dispatch not found for this Agent.")
	}
	if !expiry.After(at) {
		return empty, runtimeFault("UNAUTHORIZED", "The Agent credential has expired.")
	}
	if !row.Value.Terminal() && !row.Value.CancelRequested {
		active, err := runnerCanAdvance(ctx, view, ref, row, at)
		if err != nil {
			return empty, err
		}
		if !active {
			return empty, runtimeFault("LEASE_LOST", "The Runner dispatch no longer owns an active task lease.")
		}
	}
	return row.Value, nil
}

func (s *TenantStore) ReadRunnerTaskDispatch(ctx context.Context, in storage.TaskAccess) (_ storage.RunnerTaskDispatch, resultErr error) {
	out := storage.RunnerTaskDispatch{Targets: []storage.DispatchBinding{}}
	if !validTaskAccess(in) {
		return out, runtimeFault("VALIDATION", "Supply a valid project and task ID.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	view, _, err := s.projectRead(ctx, in.ProjectKey, in.Credential)
	if err != nil {
		return out, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	actor, expiry, err := runtimeActor(ctx, view, in.Project, in.Credential)
	if err != nil {
		return out, err
	}
	task, err := loadTaskRecord(ctx, view, in.Project, in.TaskID)
	if err != nil {
		return out, err
	}
	if actor.Owner || (!actor.Reviewer && (actor.Scope == "write" || actor.Scope == "admin")) {
		out.Targets, err = listRunnerBindings(ctx, view, in.Project)
		if err != nil {
			return out, err
		}
	}
	row, id, err := latestRunnerDispatch(ctx, view, in.ProjectKey, in.TaskID)
	if err != nil || id == "" {
		return out, err
	}
	out.Dispatch, out.RequestID, out.Evidence = &row.Value, id, row.Evidence
	at := view.observedTime().Add(leaseClockMargin)
	ref := storage.RunnerDispatchRef{ProjectKey: in.ProjectKey, RequestID: id}
	out.CanResume = !row.Value.Automatic && !row.Value.Terminal() && !row.Value.CancelRequested && !actor.Owner && !actor.Reviewer && actor.Scope != "read" &&
		actor.ID == row.Agent && row.CredentialKey == credentialKey(in.Credential) && expiry.After(at) &&
		row.ownsTask(ref, task) && task.LeaseUntil != nil && task.LeaseUntil.After(at)
	return out, nil
}

func latestRunnerDispatch(ctx context.Context, view Snapshot, key storage.ProjectKey, task string) (runtimeRunnerDispatch, string, error) {
	var empty runtimeRunnerDispatch
	id, found, err := record[string](ctx, view, runnerLatestKey(key.Project, task))
	if err != nil || !found {
		return empty, "", err
	}
	if !storage.ValidRuntimeIdentifier(id) {
		return empty, "", ErrNodeIntegrity
	}
	row, found, err := readRunnerDispatch(ctx, view, storage.RunnerDispatchRef{ProjectKey: key, RequestID: id})
	if err == nil && (!found || row.Value.TaskID != task) {
		err = ErrNodeIntegrity
	}
	return row, id, err
}

func listRunnerBindings(ctx context.Context, view Snapshot, project string) ([]storage.DispatchBinding, error) {
	ids, err := readRuntimeIDDirectory(ctx, view, runnerBindingDirectory(project))
	if err != nil {
		return nil, err
	}
	out := make([]storage.DispatchBinding, 0, len(ids))
	for _, id := range ids {
		row, found, err := readRunnerBinding(ctx, view, project, id)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, ErrNodeIntegrity
		}
		if row.Enabled {
			out = append(out, row)
		}
	}
	return out, nil
}

func (s *TenantStore) ListRuntimeRunnerTargets(ctx context.Context, key storage.ProjectKey, credential string) (_ []storage.DispatchBinding, resultErr error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	view, _, err := s.projectRead(ctx, key, credential)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	return listRunnerBindings(ctx, view, key.Project)
}

func (s *TenantStore) ListRuntimeDispatches(ctx context.Context, key storage.ProjectKey, credential string) (_ []storage.RuntimeProjectDispatch, resultErr error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	view, _, err := s.projectRead(ctx, key, credential)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	ids, err := readRuntimeIDDirectory(ctx, view, runnerTaskDirectory(key.Project))
	if err != nil {
		return nil, err
	}
	out := make([]storage.RuntimeProjectDispatch, 0, len(ids))
	for _, id := range ids {
		row, request, err := latestRunnerDispatch(ctx, view, key, id)
		if err != nil {
			return nil, err
		}
		if request == "" {
			return nil, ErrNodeIntegrity
		}
		task, err := loadTaskRecord(ctx, view, key.Project, id)
		if err != nil {
			return nil, err
		}
		out = append(out, storage.RuntimeProjectDispatch{Dispatch: row.Value, RequestID: request, SpecKey: task.Key})
	}
	return out, nil
}
