//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesRunnerCommandsAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	task := createLeaseTask(t, writer, project)
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer}
	cursor := liveProjectCursor(t, peer, project)
	input := storage.DispatchBinding{Project: project.Project, BaseURL: "http://127.0.0.1:7412", PlatformProject: "platform",
		WorkflowID: "workflow", RunnerID: "runner-first", Enabled: true, RequestID: "bind-first"}
	bind := func(s *TenantStore) (storage.DispatchBinding, error) {
		return s.PutRunnerBinding(ctx, project, testOwnerBearer, input)
	}
	faults.failBefore = context.DeadlineExceeded
	_, err := bind(writer)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	state, err := peer.ReadRunnerTaskDispatch(ctx, access)
	if err != nil || len(state.Targets) != 0 || liveProjectCursor(t, peer, project) != cursor {
		t.Fatalf("unconfirmed binding was reissued: %+v (%v)", state.Targets, err)
	}
	currentInput := input
	currentInput.RunnerID, currentInput.RequestID = "runner-next", "bind-next"
	var active storage.DispatchBinding
	faults.interruptResult = func() error {
		var err error
		active, err = peer.PutRunnerBinding(ctx, project, testOwnerBearer, currentInput)
		if err != nil || active.Version != 2 {
			t.Fatalf("update the current binding: %+v (%v)", active, err)
		}
		return context.DeadlineExceeded
	}
	first := requireRuntimeCommandReceipt(t, writer, peer, "Runner binding", bind)
	if first.ID != active.ID || first.Version != 1 || first.RunnerID != input.RunnerID {
		t.Fatalf("binding receipt lost the first Runner: %+v", first)
	}
	_, err = peer.PutRunnerBinding(ctx, project, testAgentBearer, input)
	assertRuntimeFault(t, err, "FORBIDDEN")
	changed := input
	changed.RunnerID = "different"
	_, err = peer.PutRunnerBinding(ctx, project, testOwnerBearer, changed)
	assertRuntimeFault(t, err, "CONFLICT")

	policy := storage.AutoDispatchPolicy{Project: project.Project, BindingID: active.ID, AgentID: "agent", Enabled: true, RequestID: "policy-enable"}
	enable := func(s *TenantStore) (storage.AutoDispatchPolicy, error) {
		return s.PutRunnerAutoPolicy(ctx, project, testOwnerBearer, policy)
	}
	faults.interruptResult = func() error {
		_, err := peer.PutRunnerAutoPolicy(ctx, project, testOwnerBearer, storage.AutoDispatchPolicy{RequestID: "policy-disable"})
		if err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	if original := requireRuntimeCommandReceipt(t, writer, peer, "automatic Runner policy", enable); !original.Enabled || original.BindingVersion != active.Version {
		t.Fatalf("policy receipt lost its original binding: %+v", original)
	}
	if jobs, err := peer.AutomaticRunnerWork(ctx, project.Tenant, active.BaseURL, ""); err != nil || len(jobs) != 0 {
		t.Fatalf("replaying its original policy re-enabled automatic work: %v", err)
	}

	reservation := storage.RunnerDispatchReservation{TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID,
		Credential: testAgentBearer, RequestID: "reserve-first"}, BaseURL: active.BaseURL, PlatformProject: active.PlatformProject,
		WorkflowID: active.WorkflowID, BindingID: active.ID, BindingVersion: active.Version}
	t.Run("empty manual reservation never consumes later work", func(t *testing.T) {
		empty := reservation
		empty.RequestID, empty.TaskID, empty.Labels = "empty-first", "", []string{"later"}
		reserve := func(s *TenantStore) (*storage.Dispatch, error) { return s.ReserveRunnerDispatch(ctx, empty) }
		faults.failBefore = context.DeadlineExceeded
		_, err := reserve(writer)
		assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
		before := liveProjectCursor(t, peer, project)
		faults.interruptResult = func() error {
			late := taskBatch(project, testOwnerBearer, "after-empty-runner")
			late.Drafts[0].Labels = []string{"later"}
			if _, err := peer.CreateRuntimeTasks(ctx, late); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
		if got := requireRuntimeCommandReceipt(t, writer, peer, "empty Runner reservation", reserve); got != nil || liveProjectCursor(t, peer, project) != before+1 {
			t.Fatalf("empty reservation did not preserve the later task and cursor: %+v", got)
		}
		empty.BindingVersion++
		_, err = reserve(peer)
		assertRuntimeFault(t, err, "CONFLICT")
	})
	ref := storage.RunnerDispatchRef{ProjectKey: project, RequestID: reservation.RequestID}
	reserve := func(s *TenantStore) (*storage.Dispatch, error) { return s.ReserveRunnerDispatch(ctx, reservation) }
	beforeReservation := liveProjectCursor(t, peer, project)
	faults.failBefore = context.DeadlineExceeded
	unconfirmed, err := reserve(writer)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if pending, err := peer.PendingRunnerDispatches(ctx, project.Tenant, active.BaseURL); err != nil || len(pending) != 0 ||
		unconfirmed != nil || liveProjectCursor(t, peer, project) != beforeReservation {
		t.Fatalf("unconfirmed reservation left an outbox entry or event: %+v (%v)", pending, err)
	}
	faults.interruptResult = func() error {
		disabled := currentInput
		disabled.Enabled, disabled.RequestID = false, "disable-before-start"
		if _, err := peer.PutRunnerBinding(ctx, project, testOwnerBearer, disabled); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	original := requireRuntimeCommandReceipt(t, writer, peer, "manual Runner reservation", reserve)
	if original == nil || original.Attempt != 1 || original.Start || original.TaskID != task.ID || !original.KeyedCreation() {
		t.Fatalf("reservation could not identify the original outbox entry: %+v", original)
	}
	wrong := reservation
	wrong.BindingVersion++
	_, err = peer.ReserveRunnerDispatch(ctx, wrong)
	assertRuntimeFault(t, err, "CONFLICT")
	work, err := peer.ClaimRunnerDispatch(ctx, active.BaseURL, ref)
	if err != nil || work.ClaimID == "" || work.Dispatch.Key != original.Key {
		t.Fatalf("outbox claim did not find the recovered dispatch: %v", err)
	}
	if allowed, err := peer.MayStartRunnerDispatch(ctx, active.BaseURL, ref, work.ClaimID); err != nil || allowed {
		t.Fatalf("disabled binding allowed the recovered dispatch to start: %t (%v)", allowed, err)
	}

	cancel := storage.RunnerControlCommand{Project: project.Project, RequestID: ref.RequestID, Action: "cancel", ControlRequestID: "cancel-first"}
	requestCancel := func(s *TenantStore) (storage.Dispatch, error) {
		return s.RequestRunnerCancellationWithReceipt(ctx, project.Tenant, testOwnerBearer, active.BaseURL, cancel)
	}
	var terminal storage.Dispatch
	var replacement storage.RuntimeCredentialRotation
	faults.interruptResult = func() error {
		var err error
		replacement, err = peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: project.Tenant, Project: project.Project,
			AgentID: "agent", OwnerCredential: testOwnerBearer, NewCredential: "runner-replacement-fixture", Lifetime: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		terminal, err = peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, storage.RunnerObservation{
			Status: "cancelled", Evidence: "Platform confirmed no run was created.",
		})
		if err != nil || !terminal.ReleasePending {
			t.Fatalf("settle the cancelled outbox entry: %+v (%v)", terminal, err)
		}
		return context.DeadlineExceeded
	}
	if cancelled := requireRuntimeCommandReceipt(t, writer, peer, "Runner cancellation intent", requestCancel); !cancelled.CancelRequested || cancelled.Terminal() {
		t.Fatalf("cancellation receipt lost the initial intent: %+v", cancelled)
	}

	release := storage.RunnerControlCommand{Project: project.Project, RequestID: ref.RequestID, Action: "release", ControlRequestID: "release-first"}
	faults.interruptResult = func() error {
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "advance-after-release")); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	released := requireRuntimeCommandReceipt(t, writer, peer, "Runner occupancy release", func(s *TenantStore) (storage.Dispatch, error) {
		return s.ApplySettledRunnerControlWithReceipt(ctx, project.Tenant, testOwnerBearer, release, terminal)
	})
	if released.ReleasePending || released.Key != original.Key {
		t.Fatalf("release receipt did not clear the original occupancy: %+v", released)
	}

	currentInput.RequestID = "enable-second"
	active, err = peer.PutRunnerBinding(ctx, project, testOwnerBearer, currentInput)
	if err != nil {
		t.Fatal(err)
	}
	next := reservation
	next.RequestID, next.BindingVersion, next.Credential = "reserve-second", active.Version, replacement.Token
	nextRef := storage.RunnerDispatchRef{ProjectKey: project, RequestID: next.RequestID}
	retry := storage.RunnerControlCommand{Project: project.Project, RequestID: ref.RequestID, Action: "retry", ControlRequestID: "retry-first"}
	var second *storage.Dispatch
	faults.interruptResult = func() error {
		var err error
		second, err = peer.ReserveRunnerDispatch(ctx, next)
		if err != nil || second == nil || second.Attempt != 2 || second.Key == original.Key {
			t.Fatalf("reserve the next attempt after retry: %v", err)
		}
		return context.DeadlineExceeded
	}
	replayed := requireRuntimeCommandReceipt(t, writer, peer, "Runner retry", func(s *TenantStore) (storage.Dispatch, error) {
		return s.ApplySettledRunnerControlWithReceipt(ctx, project.Tenant, testOwnerBearer, retry, released)
	})
	if replayed.Key != original.Key || replayed.Attempt != 1 {
		t.Fatalf("retry lost the original attempt acknowledgment: %+v", replayed)
	}
	secondWork, err := peer.ClaimRunnerDispatch(ctx, active.BaseURL, nextRef)
	if err != nil || secondWork.ClaimID == "" || !secondWork.CanAdvance {
		t.Fatalf("retry replay changed the second attempt's authority: %v", err)
	}
	if _, err := peer.ObserveRunnerDispatch(ctx, nextRef, secondWork.ClaimID, storage.RunnerObservation{
		RunID: "second-run", Status: "succeeded", Evidence: "Verification passed.",
	}); err != nil {
		t.Fatal(err)
	}
	previous, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, storage.RunnerObservation{
		Status: "cancelled", Evidence: "Platform confirmed no run was created.",
	})
	if err != nil || !reflect.DeepEqual(previous, terminal) {
		t.Fatalf("replaying the first terminal observation after retry changed its acknowledgment: %+v (%v)", previous, err)
	}
	current, err := peer.ReadRuntimeTask(ctx, access)
	if err != nil || current.Status != "review" || current.Revision != 1 || current.Attempt != 2 {
		t.Fatalf("second attempt did not submit the original task for review once: %+v (%v)", current, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil {
		t.Fatal(err)
	}
	var controlEvents []string
	for _, event := range page.Items {
		switch event.Kind {
		case "dispatch_reserved", "dispatch_cancel_requested", "dispatch_occupancy_released", "dispatch_retry_enabled", "task_handoff":
			controlEvents = append(controlEvents, event.Kind)
		}
	}
	want := []string{"dispatch_reserved", "dispatch_cancel_requested", "dispatch_occupancy_released", "dispatch_retry_enabled", "dispatch_reserved", "task_handoff"}
	if !reflect.DeepEqual(controlEvents, want) {
		t.Fatalf("reconciliation duplicated or skipped dispatch events: %v, want %v", controlEvents, want)
	}
	if pending, err := peer.PendingRunnerDispatches(ctx, project.Tenant, active.BaseURL); err != nil || len(pending) != 0 {
		t.Fatalf("terminal attempts left pending outbox work: %+v (%v)", pending, err)
	}
	t.Log("Six Runner command replies recovered; only the second attempt entered review")
}
