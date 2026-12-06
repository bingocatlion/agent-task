// SPDX-License-Identifier: GPL-3.0-only
package hub

import "testing"

func TestSQLiteRunnerSettings_ReconcileOriginalReceipts_WhenCommitReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Runner worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	input := DispatchBinding{Project: project, BaseURL: "https://fixture.invalid", PlatformProject: "platform",
		WorkflowID: "verify", RunnerID: "runner-one", Enabled: true, RequestID: "bind-first"}
	var replacement DispatchBinding
	lost := fail(func() {
		next := input
		next.RunnerID, next.RequestID = "runner-two", "bind-next"
		var err error
		replacement, err = peer.PutDispatchBinding(ctx, owner, next)
		if err != nil {
			t.Fatal(err)
		}
	})
	original := checkSQLiteCommandCommit(t, "save Runner binding", peer, lost, func(s *Store) (DispatchBinding, error) {
		return s.PutDispatchBinding(ctx, owner, input)
	})
	if original.Version != 1 || replacement.Version != 2 || original.RunnerID == replacement.RunnerID {
		t.Fatalf("expected distinct historical and current bindings: %+v %+v", original, replacement)
	}

	policy := AutoDispatchPolicy{Project: project, Enabled: true, BindingID: replacement.ID, AgentID: issued.ID, RequestID: "enable"}
	lost = fail(func() {
		if _, err := peer.PutAutoDispatchPolicy(ctx, owner, AutoDispatchPolicy{Project: project, RequestID: "disable"}); err != nil {
			t.Fatal(err)
		}
	})
	enabled := checkSQLiteCommandCommit(t, "enable automatic dispatch", peer, lost, func(s *Store) (AutoDispatchPolicy, error) {
		return s.PutAutoDispatchPolicy(ctx, owner, policy)
	})
	current, err := peer.AutoDispatchPolicy(ctx, owner, project)
	if err != nil || !enabled.Enabled || enabled.BindingVersion != replacement.Version ||
		current.Enabled || current.BindingID != replacement.ID || current.BindingVersion != replacement.Version {
		t.Fatalf("readback changed the disabled policy or binding: %+v (%v)", current, err)
	}
	countOwnerProvisioningEvents(t, writer, "dispatch_binding_updated", 2)
	countOwnerProvisioningEvents(t, writer, "dispatch_auto_enabled", 1)
	countOwnerProvisioningEvents(t, writer, "dispatch_auto_disabled", 1)
}

func TestSQLiteRunnerControl_ReconcilesOriginalReceipts_WhenCommitReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Runner worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := peer.Authenticate(ctx, issued.Token, "")
	if err != nil {
		t.Fatal(err)
	}
	input := prepareSQLiteRunnerControl(t, writer, owner)
	ref := RunnerDispatchRef{Project: project, RequestID: input.RequestID}
	initial, err := writer.ReserveKeyedDispatch(ctx, actor, input)
	if err != nil || initial == nil || !initial.KeyedCreation() {
		t.Fatalf("reserve first Runner attempt: %v", err)
	}
	cancel := DispatchControlInput{Project: project, RequestID: ref.RequestID, Action: "cancel", ControlRequestID: "cancel-first"}
	observed := DispatchUpdate{Project: project, RequestID: ref.RequestID, RunID: "run-first", Status: "cancelled", Result: "Runner stopped"}
	lost := fail(func() {
		if _, err := peer.db.ExecContext(ctx, "UPDATE tasks SET lease_until=0 WHERE id=?", input.TaskID); err != nil {
			t.Fatal(err)
		}
		work, err := peer.ClaimRunnerDispatch(ctx, input.BaseURL, ref)
		if err != nil || work.ClaimID == "" {
			t.Fatalf("claim settlement for the cancelled dispatch: %v", err)
		}
		terminal, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observed)
		if err != nil || terminal.Status != "cancelled" || !terminal.ReleasePending {
			t.Fatalf("expected terminal observation with occupied task: %+v (%v)", terminal, err)
		}
	})
	requested := checkSQLiteCommandCommit(t, "request Runner cancellation", peer, lost, func(s *Store) (Dispatch, error) {
		return s.RequestRunnerCancellationWithReceipt(ctx, owner, input.BaseURL, cancel)
	})
	if !requested.CancelRequested || requested.Terminal() || requested.Key != initial.Key {
		t.Fatalf("readback returned a later terminal state instead of original cancellation: %+v", requested)
	}

	release := DispatchControlInput{Project: project, RequestID: ref.RequestID, Action: "release", ControlRequestID: "release-first"}
	settled := checkSQLiteCommandCommit(t, "release Runner task occupancy", peer, fail(func() {}), func(s *Store) (Dispatch, error) {
		return s.ApplyDispatchObservation(ctx, owner, release, observed)
	})
	if settled.ReleasePending || settled.RunID != observed.RunID || settled.Status != "cancelled" {
		t.Fatalf("original release did not settle occupancy: %+v", settled)
	}

	retry := DispatchControlInput{Project: project, RequestID: ref.RequestID, Action: "retry", ControlRequestID: "retry-first"}
	var next *Dispatch
	lost = fail(func() {
		nextInput := input
		nextInput.RequestID = "dispatch-second"
		var err error
		next, err = peer.ReserveKeyedDispatch(ctx, actor, nextInput)
		if err != nil || next == nil || next.Attempt != initial.Attempt+1 || next.Key == initial.Key {
			t.Fatalf("retry did not start a distinct next attempt: %v", err)
		}
		nextRef := RunnerDispatchRef{Project: project, RequestID: nextInput.RequestID}
		work, err := peer.ClaimRunnerDispatch(ctx, nextInput.BaseURL, nextRef)
		if err != nil || work.ClaimID == "" {
			t.Fatalf("claim the second dispatch: %v", err)
		}
		result, err := peer.ObserveRunnerDispatch(ctx, nextRef, work.ClaimID, DispatchUpdate{Project: project,
			RequestID: nextRef.RequestID, RunID: "run-second", Status: "succeeded", Result: "Review evidence"})
		if err != nil || result.Status != "succeeded" || result.ReleasePending {
			t.Fatalf("settle the second dispatch: %+v (%v)", result, err)
		}
	})
	historical := checkSQLiteCommandCommit(t, "retry settled Runner task", peer, lost, func(s *Store) (Dispatch, error) {
		return s.RequeueSettledDispatch(ctx, owner, retry, settled)
	})
	current, err := peer.GetTask(ctx, owner, project, input.TaskID)
	if err != nil || current.Status != "review" || current.Attempt != next.Attempt ||
		historical.Key != initial.Key || historical.RunID != observed.RunID {
		t.Fatalf("original retry receipt affected the later review: %+v (%v)", current, err)
	}
	changed := retry
	changed.Action = "release"
	if _, err := peer.ApplyDispatchObservation(ctx, owner, changed, observed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("another control action reused the original request ID: %v", err)
	}
	countOwnerProvisioningEvents(t, writer, "dispatch_cancel_requested", 1)
	countOwnerProvisioningEvents(t, writer, "dispatch_occupancy_released", 1)
	countOwnerProvisioningEvents(t, writer, "dispatch_retry_enabled", 1)
	countOwnerProvisioningEvents(t, writer, "task_handoff", 1)
}

func TestSQLiteRunnerCancellation_StaysUnrequested_WhenCommitRollsBack(t *testing.T) {
	ctx := t.Context()
	writer, owner, issued, inject := credentialCommitFixture(t)
	actor, err := writer.Authenticate(ctx, issued.Token, "")
	if err != nil {
		t.Fatal(err)
	}
	input := prepareSQLiteRunnerControl(t, writer, owner)
	initial, err := writer.ReserveKeyedDispatch(ctx, actor, input)
	if err != nil || initial == nil {
		t.Fatalf("reserve Runner dispatch: %v", err)
	}
	cancel := DispatchControlInput{Project: input.Project, RequestID: input.RequestID, Action: "cancel", ControlRequestID: "cancel-rollback"}

	out, err := inject(false, func() {}).RequestRunnerCancellationWithReceipt(ctx, owner, input.BaseURL, cancel)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || out.Key != "" {
		t.Fatalf("rolled-back cancellation should stay unconfirmed: %v", err)
	}
	current, err := writer.ResumeManualDispatch(ctx, actor, input.Project, input.RequestID)
	if err != nil || current.Key != initial.Key || current.CancelRequested {
		t.Fatalf("readback changed the pending dispatch: %+v (%v)", current, err)
	}
	countOwnerProvisioningEvents(t, writer, "dispatch_cancel_requested", 0)

	retry, err := writer.RequestRunnerCancellationWithReceipt(ctx, owner, input.BaseURL, cancel)
	if err != nil || !retry.CancelRequested || retry.Key != initial.Key {
		t.Fatalf("explicit retry did not cancel the original dispatch: %+v (%v)", retry, err)
	}
	countOwnerProvisioningEvents(t, writer, "dispatch_cancel_requested", 1)
}

func prepareSQLiteRunnerControl(t *testing.T, writer *Store, owner Actor) DispatchInput {
	t.Helper()
	ctx := t.Context()
	const project = "demo"
	task, err := writer.CreateTask(ctx, owner, CreateTaskInput{
		Project: project, RequestID: "create-control-task", TaskDraft: TaskDraft{Title: "Verify Runner control"},
	})
	if err != nil {
		t.Fatal(err)
	}
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project,
		BaseURL: "https://fixture.invalid", PlatformProject: "platform", WorkflowID: "verify", RunnerID: "runner-one", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	return DispatchInput{ClaimInput: ClaimInput{Project: project}, TaskID: task.ID, RequestID: "dispatch-first",
		BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID}
}
