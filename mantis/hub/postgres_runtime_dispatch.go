// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"
	"strings"

	"mantis.local/mantis/hub/storage"
)

// RunnerDispatchProcessor reconciles an already reserved outbox record using
// the server's execution platform credential.
type RunnerDispatchProcessor func(ctx context.Context, ref storage.RunnerDispatchRef, allowStart bool) (Dispatch, error)

// RunnerDispatchVerifier checks a saved terminal result against its upstream key.
type RunnerDispatchVerifier func(context.Context, Dispatch) error

type runtimeExecutionProjects interface {
	ListRuntimeRunnerTargets(context.Context, storage.ProjectKey, string) ([]storage.DispatchBinding, error)
}

type runtimeRunnerViews interface {
	ListRuntimeDispatches(context.Context, storage.ProjectKey, string) ([]storage.RuntimeProjectDispatch, error)
}

type runtimeDispatchLinks interface {
	ReadRunnerDispatchLink(context.Context, storage.RunnerDispatchRef, string) (storage.Dispatch, error)
}

func (s *PostgresRuntime) dispatchLink(ctx context.Context, backend runtimeDispatchLinks, actor Actor, project, request string) (DispatchLink, error) {
	if err := projectAccess(actor, project); err != nil {
		return DispatchLink{}, err
	}
	if !validID(request) {
		return DispatchLink{}, fault("VALIDATION", "A request ID is required.")
	}
	ref := storage.RunnerDispatchRef{ProjectKey: s.projectKey(project), RequestID: request}
	d, err := backend.ReadRunnerDispatchLink(ctx, ref, actor.runtimeCredential)
	if err != nil {
		return DispatchLink{}, err
	}
	return DispatchLink{DispatchView: runtimeDispatchView(request, d), TaskID: d.TaskID}, nil
}

func (s *PostgresRuntime) runnerExecutions() storage.RunnerExecutions {
	if s.features != nil {
		return s.features.RunnerDispatches()
	}
	backend, _ := s.schema.(storage.RunnerExecutions)
	return backend
}

func (s *PostgresRuntime) runnerAutoPolicy(ctx context.Context, backend storage.RunnerDispatches, actor Actor, project string) (AutoDispatchPolicy, error) {
	if err := ownerOnly(actor); err != nil {
		return AutoDispatchPolicy{}, err
	}
	if err := projectAccess(actor, project); err != nil {
		return AutoDispatchPolicy{}, err
	}
	return backend.ReadRunnerAutoPolicy(ctx, s.projectKey(project), actor.runtimeCredential)
}

func (s *PostgresRuntime) putRunnerAutoPolicy(ctx context.Context, backend storage.RunnerDispatches, actor Actor, input AutoDispatchPolicy) (AutoDispatchPolicy, error) {
	if err := validateAutoDispatchPolicy(actor, input); err != nil {
		return AutoDispatchPolicy{}, err
	}
	return backend.PutRunnerAutoPolicy(ctx, s.projectKey(input.Project), actor.runtimeCredential, input)
}

func (s *PostgresRuntime) submitRunnerDispatch(ctx context.Context, actor Actor, in DispatchInput, platform string, process RunnerDispatchProcessor) (Dispatch, error) {
	if process == nil {
		return Dispatch{}, fault("CONFLICT", "This Hub has no configured execution platform.")
	}
	if err := workerAccess(actor, in.Project); err != nil {
		return Dispatch{}, err
	}
	if !validID(in.RequestID) {
		return Dispatch{}, fault("VALIDATION", "A request ID is required.")
	}
	ref := storage.RunnerDispatchRef{ProjectKey: s.projectKey(in.Project), RequestID: in.RequestID}
	current, err := s.reserveOrResumeRunner(ctx, actor, ref, in, platform)
	if err != nil || current.Terminal() || current.CancelRequested {
		return current, err
	}
	if current.Target == nil || current.Target.BaseURL != platform {
		return current, fault("CONFLICT", "The saved dispatch binding does not match the configured platform.")
	}
	return process(ctx, ref, true)
}

func (s *PostgresRuntime) controlRunnerDispatch(ctx context.Context, actor Actor, in DispatchControlInput, platform string,
	process RunnerDispatchProcessor, verify RunnerDispatchVerifier,
) (Dispatch, error) {
	if err := validateDispatchControl(actor, in); err != nil {
		return Dispatch{}, err
	}
	backend := s.runnerExecutions()
	var receipts storage.RuntimeRunnerControlReceipts
	if in.ControlRequestID != "" {
		var supported bool
		receipts, supported = backend.(storage.RuntimeRunnerControlReceipts)
		if !supported {
			return Dispatch{}, fault("VALIDATION", "This storage adapter does not support a control request ID.")
		}
		if prior, found, err := receipts.ReadRunnerControlReceipt(ctx, s.tenant, actor.runtimeCredential, in); err != nil || found {
			return prior, err
		}
	}
	if process == nil || verify == nil {
		return Dispatch{}, fault("CONFLICT", "This Hub has no configured execution platform.")
	}
	if in.Action == "cancel" && receipts != nil {
		return receipts.RequestRunnerCancellationWithReceipt(ctx, s.tenant, actor.runtimeCredential, platform, in)
	}
	ref := in.Ref(s.tenant)
	current, err := backend.BeginRunnerControl(ctx, ref, actor.runtimeCredential, platform, in.Action == "cancel")
	if err != nil {
		return current, err
	}
	if in.Action == "retry" && (current.ReleasePending || (current.Status != "failed" && current.Status != "cancelled")) {
		return current, fault("CONFLICT", "Only a settled failed or cancelled attempt can be retried after releasing occupancy.")
	}
	if !current.Terminal() && receipts != nil {
		return current, fault("CONFLICT", "Release requires a settled dispatch.")
	}
	if !current.Terminal() {
		current, err = process(ctx, ref, false)
		if err != nil {
			return current, err
		}
	}
	if in.Action == "release" && !current.Terminal() {
		return current, fault("CONFLICT", "The platform has not confirmed the execution has stopped. Occupancy is retained.")
	}
	if receipts != nil {
		if in.Action == "retry" || current.ReleasePending {
			if err := verify(ctx, current); err != nil {
				return current, err
			}
		}
		return receipts.ApplySettledRunnerControlWithReceipt(ctx, s.tenant, actor.runtimeCredential, in, current)
	}
	if in.Action != "retry" && (in.Action != "release" || !current.ReleasePending) {
		return current, nil
	}
	if err := verify(ctx, current); err != nil {
		return current, err
	}
	return backend.ApplySettledRunnerControl(ctx, ref, actor.runtimeCredential, in.Action, current)
}

func (s *PostgresRuntime) reserveOrResumeRunner(ctx context.Context, actor Actor, ref storage.RunnerDispatchRef, in DispatchInput, platform string) (Dispatch, error) {
	backend := s.runnerExecutions()
	if in.Resume {
		return backend.ResumeRunnerDispatch(ctx, ref, actor.runtimeCredential)
	}
	sourceRequest, err := json.Marshal(in)
	if err != nil {
		return Dispatch{}, err
	}
	in.BaseURL = strings.TrimRight(in.BaseURL, "/")
	if in.BaseURL != platform {
		return Dispatch{}, fault("FORBIDDEN", "The Hub has no server credential for that LoopForge instance.")
	}
	if err := validateDispatchReservation(in); err != nil {
		return Dispatch{}, err
	}
	reservation := runnerReservation(ref.ProjectKey, in)
	reservation.Credential = actor.runtimeCredential
	reservation.SQLiteRequestFingerprint = hash(string(sourceRequest))
	dispatch, err := backend.ReserveRunnerDispatch(ctx, reservation)
	if err != nil {
		return Dispatch{}, err
	}
	if dispatch == nil {
		return Dispatch{}, fault("CONFLICT", "No eligible Hub task in the selected project or change.")
	}
	return *dispatch, nil
}

func runnerReservation(key storage.ProjectKey, in DispatchInput) storage.RunnerDispatchReservation {
	return storage.RunnerDispatchReservation{
		TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: key, TaskID: in.TaskID, Change: in.Change,
			Labels: in.Labels, RequestID: in.RequestID},
		BaseURL: strings.TrimRight(in.BaseURL, "/"), PlatformProject: in.PlatformProject, WorkflowID: in.WorkflowID,
		BindingID: in.BindingID, BindingVersion: in.BindingVersion,
	}
}

func (s *PostgresRuntime) taskDispatch(ctx context.Context, actor Actor, project, task string) (TaskDispatchView, error) {
	if err := projectAccess(actor, project); err != nil {
		return TaskDispatchView{}, err
	}
	if !validID(task) {
		return TaskDispatchView{}, fault("VALIDATION", "A task ID is required.")
	}
	row, err := s.runnerExecutions().ReadRunnerTaskDispatch(ctx, s.taskAccess(actor, project, task))
	out := TaskDispatchView{Targets: row.Targets}
	if err != nil || row.Dispatch == nil {
		return out, err
	}
	view := runtimeDispatchView(row.RequestID, *row.Dispatch)
	view.CanResume, view.Evidence = row.CanResume, row.Evidence
	out.Dispatch = &view
	return out, nil
}

func runtimeDispatchView(requestID string, d Dispatch) DispatchView {
	out := DispatchView{RequestID: requestID, Attempt: d.Attempt, Status: d.Status, RunID: d.RunID,
		CancelRequested: d.CancelRequested, ReleasePending: d.ReleasePending, Automatic: d.Automatic}
	out.setTarget(d.Target)
	return out
}

func (s *PostgresRuntime) projectDispatches(ctx context.Context, actor Actor, project string) ([]ProjectDispatchView, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	backend, ok := s.schema.(runtimeRunnerViews)
	if !ok {
		return nil, fault("NOT_FOUND", "Project Runner history is unavailable for this storage backend.")
	}
	rows, err := backend.ListRuntimeDispatches(ctx, s.projectKey(project), actor.runtimeCredential)
	if err != nil {
		return nil, err
	}
	out := make([]ProjectDispatchView, 0, len(rows))
	for _, row := range rows {
		out = append(out, ProjectDispatchView{DispatchView: runtimeDispatchView(row.RequestID, row.Dispatch),
			TaskID: row.TaskID, Title: row.Title, SpecKey: row.SpecKey})
	}
	return out, nil
}
