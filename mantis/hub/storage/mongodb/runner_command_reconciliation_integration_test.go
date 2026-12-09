//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyMongoRunnerReadback(t *testing.T, writer, peer *Store) {
	t.Helper()
	t.Run("empty manual reservation never consumes later work", func(t *testing.T) {
		ctx := t.Context()
		key, _, credential := mongoRunnerCommandFixture(t, writer, "empty-runner-readback")
		binding := putMongoRunnerFixtureBinding(t, writer, key)
		input := mongoRunnerReservation(key, "", credential, binding, "empty-first")
		input.Labels = []string{"later"}
		reserve := func(s *Store) (*storage.Dispatch, error) { return s.ReserveRunnerDispatch(ctx, input) }
		stop := rejectPlanControlCommit(t, writer)
		_, err := reserve(writer)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		var taskID string
		original := recoverMongoWorkerResult(t, writer, peer, "empty Runner reservation", reserve, func(*storage.Dispatch) {
			draft := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: reconciliationOwner},
				RequestID: "later-task", InputSHA256: digestCredential("later-task"), Drafts: []storage.RuntimeTaskDraft{{Ref: "later", Title: "Late task", Labels: []string{"later"}}}}
			tasks, err := peer.CreateRuntimeTasks(ctx, draft)
			if err != nil || len(tasks) != 1 {
				t.Fatalf("create late task: %v", err)
			}
			taskID = tasks[0].ID
		})
		if current, err := reserve(peer); original != nil || current != nil || err != nil {
			t.Fatalf("empty reservation did not replay unchanged: %+v (%v)", current, err)
		}
		if pending, err := peer.PendingRunnerDispatches(ctx, key.Tenant, binding.BaseURL); err != nil || len(pending) != 0 {
			t.Fatalf("empty reservation created pending work: %+v (%v)", pending, err)
		}
		input.BindingVersion++
		_, err = reserve(peer)
		assertClaimFault(t, err, "CONFLICT")
		input.BindingVersion, input.RequestID = binding.Version, "next-selection"
		if next, err := reserve(peer); err != nil || next == nil || next.TaskID != taskID || next.Attempt != 1 {
			t.Fatalf("new request did not reserve the later task: %+v (%v)", next, err)
		}
		ref := storage.RunnerDispatchRef{ProjectKey: key, RequestID: input.RequestID}
		work := claimMongoRunnerCommand(t, peer, ref, binding)
		finishMongoRunnerCommand(t, peer, ref, work.ClaimID, "later-fixture-run", "succeeded")
	})
	t.Run("Runner receipts under a write lock preserve the disabled target and original dispatch", func(t *testing.T) {
		verifyMongoLockedRunnerReceipts(t, writer, peer)
	})
	t.Run("Runner control receipts under a write lock preserve the next attempt in review", func(t *testing.T) {
		verifyMongoLockedRunnerControls(t, writer, peer)
	})
	t.Run("binding recovery leaves the newer binding active", func(t *testing.T) {
		ctx := t.Context()
		key, task, credential := mongoRunnerCommandFixture(t, writer, "binding-readback")
		access := storage.TaskAccess{ProjectKey: key, TaskID: task, Credential: credential}
		in := mongoRunnerBindingInput(key)
		bind := func(s *Store) (storage.DispatchBinding, error) {
			return s.PutRunnerBinding(ctx, key, reconciliationOwner, in)
		}
		before := mongoPlanControlCursor(t, peer, key)
		stop := rejectPlanControlCommit(t, writer)
		_, err := bind(writer)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		state, err := peer.ReadRunnerTaskDispatch(ctx, access)
		if err != nil || len(state.Targets) != 0 {
			t.Fatalf("rejected commit left a Runner binding: %+v (%v)", state, err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
		first := recoverMongoWorkerResult(t, writer, peer, "Runner binding", bind, func(storage.DispatchBinding) {
			next := in
			next.RequestID, next.RunnerID = "bind-next", "runner-next"
			if _, err := peer.PutRunnerBinding(ctx, key, reconciliationOwner, next); err != nil {
				t.Fatal(err)
			}
		})
		state, err = peer.ReadRunnerTaskDispatch(ctx, access)
		if err != nil || len(state.Targets) != 1 || state.Targets[0].ID != first.ID ||
			state.Targets[0].RunnerID != "runner-next" || state.Targets[0].Version != 2 || first.RunnerID != in.RunnerID || first.Version != 1 {
			t.Fatalf("recovery changed the newer Runner binding: %+v, original %+v (%v)", state.Targets, first, err)
		}
		_, err = peer.PutRunnerBinding(ctx, key, credential, in)
		assertClaimFault(t, err, "FORBIDDEN")
		in.RunnerID = "other-runner"
		_, err = bind(peer)
		assertClaimFault(t, err, "CONFLICT")
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})

	t.Run("policy recovery leaves later automatic dispatch disabled", func(t *testing.T) {
		ctx := t.Context()
		key, _, _ := mongoRunnerCommandFixture(t, writer, "policy-readback")
		binding := putMongoRunnerFixtureBinding(t, writer, key)
		before := mongoPlanControlCursor(t, peer, key)
		in := storage.AutoDispatchPolicy{Project: key.Project, BindingID: binding.ID, AgentID: key.Project, Enabled: true, RequestID: "enable-first"}
		first := recoverMongoWorkerResult(t, writer, peer, "automatic Runner policy", func(s *Store) (storage.AutoDispatchPolicy, error) {
			return s.PutRunnerAutoPolicy(ctx, key, reconciliationOwner, in)
		}, func(storage.AutoDispatchPolicy) {
			if _, err := peer.PutRunnerAutoPolicy(ctx, key, reconciliationOwner, storage.AutoDispatchPolicy{RequestID: "disable-next"}); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRunnerAutoPolicy(ctx, key, reconciliationOwner)
		if err != nil || current.Enabled || current.BindingID != binding.ID || !first.Enabled || first.BindingVersion != binding.Version {
			t.Fatalf("original policy recovery changed the current policy: %+v, original %+v (%v)", current, first, err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})

	t.Run("manual reservation recovers the same dispatch and honors a later disable", func(t *testing.T) {
		ctx := t.Context()
		key, task, credential := mongoRunnerCommandFixture(t, writer, "reserve-readback")
		binding := putMongoRunnerFixtureBinding(t, writer, key)
		in := mongoRunnerReservation(key, task, credential, binding, "reserve-first")
		ref := storage.RunnerDispatchRef{ProjectKey: key, RequestID: in.RequestID}
		before := mongoPlanControlCursor(t, peer, key)
		reserve := func(s *Store) (*storage.Dispatch, error) { return s.ReserveRunnerDispatch(ctx, in) }
		stop := rejectPlanControlCommit(t, writer)
		result, err := reserve(writer)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		pending, err := peer.PendingRunnerDispatches(ctx, key.Tenant, binding.BaseURL)
		if err != nil || result != nil || len(pending) != 0 {
			t.Fatalf("rejected reservation left pending work: %+v (%v)", pending, err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
		original := recoverMongoWorkerResult(t, writer, peer, "manual Runner reservation", reserve, func(*storage.Dispatch) {
			disabled := mongoRunnerBindingInput(key)
			disabled.Enabled, disabled.RequestID = false, "disable-before-start"
			if _, err := peer.PutRunnerBinding(ctx, key, reconciliationOwner, disabled); err != nil {
				t.Fatal(err)
			}
		})
		if original == nil || original.TaskID != task || original.Attempt != 1 || original.Start || !original.KeyedCreation() {
			t.Fatalf("recovery did not return the persisted attempt: %+v", original)
		}
		in.BindingVersion++
		_, err = reserve(peer)
		assertClaimFault(t, err, "CONFLICT")
		work := claimMongoRunnerCommand(t, peer, ref, binding)
		allowed, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
		if err != nil || allowed || work.Dispatch.Key != original.Key {
			t.Fatalf("disabled binding allowed a new start or changed the recovered dispatch: %+v (%v)", work, err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})

	t.Run("edited binding prevents a new start under the old Runner target", func(t *testing.T) {
		ctx := t.Context()
		key, task, credential := mongoRunnerCommandFixture(t, writer, "start-fence")
		binding := putMongoRunnerFixtureBinding(t, writer, key)
		ref, _ := reserveMongoRunnerCommand(t, writer, mongoRunnerReservation(key, task, credential, binding, "reserve-first"))
		work := claimMongoRunnerCommand(t, peer, ref, binding)
		allowed, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
		if err != nil || !allowed {
			t.Fatalf("current binding did not authorize the start: %t (%v)", allowed, err)
		}
		next := mongoRunnerBindingInput(key)
		next.RequestID, next.RunnerID = "bind-next", "runner-next"
		if _, err := peer.PutRunnerBinding(ctx, key, reconciliationOwner, next); err != nil {
			t.Fatal(err)
		}
		allowed, err = writer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
		if err != nil || allowed {
			t.Fatalf("superseded binding authorized a new Runner start: %t (%v)", allowed, err)
		}
	})

	t.Run("cancellation recovers original intent after terminal observation", func(t *testing.T) {
		ctx := t.Context()
		key, task, credential := mongoRunnerCommandFixture(t, writer, "cancel-readback")
		binding := putMongoRunnerFixtureBinding(t, writer, key)
		ref, first := reserveMongoRunnerCommand(t, writer, mongoRunnerReservation(key, task, credential, binding, "reserve-first"))
		work := claimMongoRunnerCommand(t, peer, ref, binding)
		before := mongoPlanControlCursor(t, peer, key)
		in := storage.RunnerControlCommand{Project: key.Project, RequestID: ref.RequestID, Action: "cancel", ControlRequestID: "cancel-first"}
		cancelled := recoverMongoWorkerResult(t, writer, peer, "Runner cancellation", func(s *Store) (storage.Dispatch, error) {
			return s.RequestRunnerCancellationWithReceipt(ctx, key.Tenant, reconciliationOwner, binding.BaseURL, in)
		}, func(storage.Dispatch) { finishMongoRunnerCommand(t, peer, ref, work.ClaimID, "", "cancelled") })
		row, err := peer.readRunnerDispatch(ctx, runnerRefID(ref))
		if err != nil || !cancelled.CancelRequested || cancelled.Terminal() || row.Value.Status != "cancelled" || cancelled.Key != first.Key {
			t.Fatalf("recovering intent changed the settled attempt: %+v, intent %+v (%v)", row.Value, cancelled, err)
		}
		changed := in
		changed.Action = "retry"
		_, err = peer.ApplySettledRunnerControlWithReceipt(ctx, key.Tenant, reconciliationOwner, changed, row.Value)
		assertClaimFault(t, err, "CONFLICT")
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})

	for _, action := range []string{"release", "retry"} {
		t.Run(action+" recovery preserves the second attempt and its review", func(t *testing.T) {
			ctx := t.Context()
			key, task, credential := mongoRunnerCommandFixture(t, writer, action+"-readback")
			binding := putMongoRunnerFixtureBinding(t, writer, key)
			ref, first := reserveMongoRunnerCommand(t, writer, mongoRunnerReservation(key, task, credential, binding, "reserve-first"))
			work := claimMongoRunnerCommand(t, peer, ref, binding)
			rotation, err := peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project,
				AgentID: key.Project, OwnerCredential: reconciliationOwner, NewCredential: "runner-replacement-" + action, Lifetime: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			settled := finishMongoRunnerCommand(t, peer, ref, work.ClaimID, "first-run", "cancelled")
			if !settled.ReleasePending {
				t.Fatal("expected revoked authority to leave occupancy for the Owner")
			}
			if action == "retry" {
				settled, err = peer.ApplySettledRunnerControl(ctx, ref, reconciliationOwner, "release", settled)
				if err != nil {
					t.Fatal(err)
				}
			}
			before := mongoPlanControlCursor(t, peer, key)
			in := storage.RunnerControlCommand{Project: key.Project, RequestID: ref.RequestID, Action: action, ControlRequestID: action + "-first"}
			original := recoverMongoWorkerResult(t, writer, peer, "Runner "+action, func(s *Store) (storage.Dispatch, error) {
				return s.ApplySettledRunnerControlWithReceipt(ctx, key.Tenant, reconciliationOwner, in, settled)
			}, func(confirmed storage.Dispatch) {
				if action == "release" {
					if _, err := peer.ApplySettledRunnerControl(ctx, ref, reconciliationOwner, "retry", confirmed); err != nil {
						t.Fatal(err)
					}
				}
				nextRef, next := reserveMongoRunnerCommand(t, peer, mongoRunnerReservation(key, task, rotation.Token, binding, "reserve-second"))
				if next.Attempt != 2 || next.Key == first.Key {
					t.Fatalf("second reservation did not get a new attempt: %+v", next)
				}
				nextWork := claimMongoRunnerCommand(t, peer, nextRef, binding)
				finishMongoRunnerCommand(t, peer, nextRef, nextWork.ClaimID, "second-run", "succeeded")
			})
			current, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: task, Credential: reconciliationOwner})
			if err != nil || current.Status != "review" || current.Attempt != 2 || current.Revision != 1 ||
				original.Key != first.Key || original.Attempt != 1 || original.ReleasePending {
				t.Fatalf("control recovery changed the second attempt's review: %+v, original %+v (%v)", current, original, err)
			}
			want := int64(3)
			if action == "release" {
				want++
			}
			assertMongoWorkerEventDelta(t, peer, key, before, want)
		})
	}
}

func verifyMongoLockedRunnerReceipts(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key, task, credential := mongoIsolatedRunnerCommandFixture(t, writer, "runner-lock-receipts")
	bindingInput := mongoRunnerBindingInput(key)
	binding := putMongoRunnerFixtureBinding(t, writer, key)
	policyInput := storage.AutoDispatchPolicy{Project: key.Project, BindingID: binding.ID, AgentID: key.Project, Enabled: true, RequestID: "locked-policy"}
	if _, err := writer.PutRunnerAutoPolicy(ctx, key, reconciliationOwner, policyInput); err != nil {
		t.Fatal(err)
	}
	reservation := mongoRunnerReservation(key, task, credential, binding, "locked-reservation")
	ref, first := reserveMongoRunnerCommand(t, writer, reservation)
	if _, err := peer.PutRunnerAutoPolicy(ctx, key, reconciliationOwner, storage.AutoDispatchPolicy{RequestID: "locked-disable-policy"}); err != nil {
		t.Fatal(err)
	}
	next := bindingInput
	next.Enabled, next.RunnerID, next.RequestID = false, "runner-newer", "locked-disable-binding"
	if _, err := peer.PutRunnerBinding(ctx, key, reconciliationOwner, next); err != nil {
		t.Fatal(err)
	}
	before := mongoPlanControlCursor(t, peer, key)
	unlock := lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
		if err := writer.admitTenantWrite(tx, tenantWriteLane(keyForProject(key))); err != nil {
			return err
		}
		_, err := writer.loadLeaseProject(tx, key, false)
		return err
	})
	t.Run("binding", func(t *testing.T) {
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		out, err := peer.PutRunnerBinding(limited, key, reconciliationOwner, bindingInput)
		if err != nil || out.Version != binding.Version || out.RunnerID != binding.RunnerID || !out.Enabled {
			t.Fatalf("Runner binding replay under write lock: %+v (%v)", out, err)
		}
		_, err = peer.PutRunnerBinding(limited, key, credential, bindingInput)
		assertClaimFault(t, err, "FORBIDDEN")
	})
	t.Run("automatic dispatch policy", func(t *testing.T) {
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		out, err := peer.PutRunnerAutoPolicy(limited, key, reconciliationOwner, policyInput)
		if err != nil || !out.Enabled || out.BindingID != binding.ID || out.BindingVersion != binding.Version {
			t.Fatalf("Runner auto policy replay under write lock: %+v (%v)", out, err)
		}
		changed := policyInput
		changed.Enabled = false
		_, err = peer.PutRunnerAutoPolicy(limited, key, reconciliationOwner, changed)
		assertClaimFault(t, err, "CONFLICT")
	})
	t.Run("manual reservation", func(t *testing.T) {
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		out, err := peer.ReserveRunnerDispatch(limited, reservation)
		if err != nil || out == nil || out.Key != first.Key || out.Attempt != first.Attempt || out.Start || out.Target == nil || out.Target.Version != binding.Version {
			t.Fatalf("Runner reservation replay under write lock: %+v (%v)", out, err)
		}
		changed := reservation
		changed.BindingVersion++
		_, err = peer.ReserveRunnerDispatch(limited, changed)
		assertClaimFault(t, err, "CONFLICT")
	})
	unlock()
	currentBinding, err := peer.readRunnerBindingByID(ctx, keyForProject(key), binding.ID)
	if err != nil || currentBinding.Version != 2 || currentBinding.Enabled || currentBinding.RunnerID != next.RunnerID {
		t.Fatalf("receipt replay changed the newer binding: %+v (%v)", currentBinding, err)
	}
	currentPolicy, err := peer.ReadRunnerAutoPolicy(ctx, key, reconciliationOwner)
	if err != nil || currentPolicy.Enabled {
		t.Fatalf("receipt replay re-enabled automatic dispatch: %+v (%v)", currentPolicy, err)
	}
	pending, err := peer.PendingRunnerDispatches(ctx, key.Tenant, binding.BaseURL)
	if err != nil || len(pending) != 1 || pending[0] != ref {
		t.Fatalf("receipt replay changed the original pending dispatch: %+v (%v)", pending, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}

func verifyMongoLockedRunnerControls(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key, task, credential := mongoIsolatedRunnerCommandFixture(t, writer, "runner-lock-controls")
	binding := putMongoRunnerFixtureBinding(t, writer, key)
	ref, original := reserveMongoRunnerCommand(t, writer, mongoRunnerReservation(key, task, credential, binding, "control-attempt-first"))
	work := claimMongoRunnerCommand(t, peer, ref, binding)
	cancel := storage.RunnerControlCommand{Project: key.Project, RequestID: ref.RequestID, Action: "cancel", ControlRequestID: "locked-cancel"}
	t.Run("first preflight leaves the injected commit fault for the control write", func(t *testing.T) {
		before := mongoPlanControlCursor(t, peer, key)
		stop := rejectPlanControlCommit(t, writer)
		if _, found, err := peer.ReadRunnerControlReceipt(ctx, key.Tenant, reconciliationOwner, cancel); err != nil || found {
			t.Fatalf("expected a clean cancellation receipt miss before the first commit: found=%t (%v)", found, err)
		}
		_, err := writer.RequestRunnerCancellationWithReceipt(ctx, key.Tenant, reconciliationOwner, binding.BaseURL, cancel)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
	})
	intent, err := writer.RequestRunnerCancellationWithReceipt(ctx, key.Tenant, reconciliationOwner, binding.BaseURL, cancel)
	if err != nil || !intent.CancelRequested || intent.Terminal() {
		t.Fatalf("seed Runner cancellation intent: %+v (%v)", intent, err)
	}
	rotated, err := peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: key.Project,
		OwnerCredential: reconciliationOwner, NewCredential: "locked-runner-control-replacement", Lifetime: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	settled := finishMongoRunnerCommand(t, peer, ref, work.ClaimID, "locked-control-first-run", "cancelled")
	if !settled.ReleasePending {
		t.Fatal("first dispatch should retain its occupancy until the Owner releases it")
	}
	release := storage.RunnerControlCommand{Project: key.Project, RequestID: ref.RequestID, Action: "release", ControlRequestID: "locked-release"}
	released, err := writer.ApplySettledRunnerControlWithReceipt(ctx, key.Tenant, reconciliationOwner, release, settled)
	if err != nil || released.ReleasePending {
		t.Fatalf("seed Runner release: %+v (%v)", released, err)
	}
	retry := storage.RunnerControlCommand{Project: key.Project, RequestID: ref.RequestID, Action: "retry", ControlRequestID: "locked-retry"}
	retried, err := writer.ApplySettledRunnerControlWithReceipt(ctx, key.Tenant, reconciliationOwner, retry, released)
	if err != nil || retried.Key != original.Key || retried.ReleasePending {
		t.Fatalf("seed Runner retry: %+v (%v)", retried, err)
	}
	nextRef, next := reserveMongoRunnerCommand(t, peer, mongoRunnerReservation(key, task, rotated.Token, binding, "control-attempt-second"))
	if next.Attempt != 2 || next.Key == original.Key {
		t.Fatalf("second reservation did not get an independent attempt: %+v", next)
	}
	newWork := claimMongoRunnerCommand(t, writer, nextRef, binding)
	finishMongoRunnerCommand(t, peer, nextRef, newWork.ClaimID, "locked-control-second-run", "succeeded")
	before := mongoPlanControlCursor(t, writer, key)
	unlock := lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
		if err := writer.admitTenantWrite(tx, tenantWriteLane(keyForProject(key))); err != nil {
			return err
		}
		_, err := writer.loadLeaseProject(tx, key, false)
		return err
	})
	t.Run("terminal replay preserves the first response after release and retry", func(t *testing.T) {
		limited, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		replay, err := peer.ObserveRunnerDispatch(limited, ref, work.ClaimID, storage.RunnerObservation{
			RunID: settled.RunID, Status: settled.Status, Evidence: "Fixture observation",
		})
		if err != nil || replay.ReleasePending != settled.ReleasePending || replay.Key != settled.Key || replay.Status != settled.Status {
			t.Fatalf("terminal replay changed the original release_pending from %t to %t: %v", settled.ReleasePending, replay.ReleasePending, err)
		}
	})
	t.Run("read-only inspection before release or retry", func(t *testing.T) {
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		out, err := peer.BeginRunnerControl(limited, ref, reconciliationOwner, binding.BaseURL, false)
		if err != nil || out.Key != original.Key || out.Status != "cancelled" || out.Attempt != 1 || out.ReleasePending {
			t.Fatalf("Runner inspection under write lock: %+v (%v)", out, err)
		}
	})
	for _, test := range []struct {
		input storage.RunnerControlCommand
		want  storage.Dispatch
	}{{cancel, intent}, {release, released}, {retry, retried}} {
		t.Run(test.input.Action, func(t *testing.T) {
			limited, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			replay := func(token string, input storage.RunnerControlCommand) (storage.Dispatch, error) {
				if input.Action == "cancel" {
					return peer.RequestRunnerCancellationWithReceipt(limited, key.Tenant, token, binding.BaseURL, input)
				}
				return peer.ApplySettledRunnerControlWithReceipt(limited, key.Tenant, token, input, released)
			}
			out, err := replay(reconciliationOwner, test.input)
			if err != nil || out.Key != test.want.Key || out.Attempt != test.want.Attempt || out.Status != test.want.Status ||
				out.CancelRequested != test.want.CancelRequested || out.ReleasePending != test.want.ReleasePending {
				t.Fatalf("Runner %s replay under write lock: %+v (%v)", test.input.Action, out, err)
			}
			prior, found, err := peer.ReadRunnerControlReceipt(limited, key.Tenant, reconciliationOwner, test.input)
			if err != nil || !found || prior.Key != out.Key || prior.Status != out.Status {
				t.Fatalf("control receipt lookup disagrees with replay: %+v (%v)", prior, err)
			}
			_, err = replay(rotated.Token, test.input)
			assertClaimFault(t, err, "FORBIDDEN")
			changed := test.input
			changed.RequestID = nextRef.RequestID
			_, err = replay(reconciliationOwner, changed)
			assertClaimFault(t, err, "CONFLICT")
		})
	}
	unlock()
	current, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: task, Credential: reconciliationOwner})
	if err != nil || current.Status != "review" || current.Attempt != 2 || current.Revision != 1 {
		t.Fatalf("control replay changed the second attempt's review: %+v (%v)", current, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}

func mongoIsolatedRunnerCommandFixture(t *testing.T, store *Store, label string) (storage.ProjectKey, string, string) {
	t.Helper()
	key := storage.ProjectKey{Tenant: label, Project: label}
	if err := store.BootstrapRuntimeOwner(t.Context(), key.Tenant, reconciliationOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateRuntimeProject(t.Context(), key, reconciliationOwner, "done"); err != nil {
		t.Fatal(err)
	}
	return seedMongoRunnerCommandTask(t, store, key, label)
}

func mongoRunnerCommandFixture(t *testing.T, store *Store, label string) (storage.ProjectKey, string, string) {
	t.Helper()
	key := reconciliationProject(t, store, label)
	return seedMongoRunnerCommandTask(t, store, key, label)
}

func seedMongoRunnerCommandTask(t *testing.T, store *Store, key storage.ProjectKey, label string) (storage.ProjectKey, string, string) {
	t.Helper()
	credential := createReconciliationAgent(t, store, key, label)
	batch := reconciliationBatch(key, "runner-task", reconciliationOwner, "Verify a Runner receipt")
	fingerprintReconciliationBatch(t, &batch)
	tasks, err := store.CreateRuntimeTasks(t.Context(), batch)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("could not create the Runner fixture task: %v", err)
	}
	return key, tasks[0].ID, credential
}

func mongoRunnerBindingInput(key storage.ProjectKey) storage.DispatchBinding {
	return storage.DispatchBinding{Project: key.Project, BaseURL: "http://127.0.0.1:7412", PlatformProject: "fixture",
		WorkflowID: "verify", RunnerID: "runner-first", Enabled: true, RequestID: "bind-first"}
}

func putMongoRunnerFixtureBinding(t *testing.T, store *Store, key storage.ProjectKey) storage.DispatchBinding {
	t.Helper()
	binding, err := store.PutRunnerBinding(t.Context(), key, reconciliationOwner, mongoRunnerBindingInput(key))
	if err != nil {
		t.Fatal(err)
	}
	return binding
}

func mongoRunnerReservation(key storage.ProjectKey, task, credential string, binding storage.DispatchBinding, request string) storage.RunnerDispatchReservation {
	return storage.RunnerDispatchReservation{TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: key, TaskID: task, Credential: credential, RequestID: request},
		BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID, BindingID: binding.ID, BindingVersion: binding.Version}
}

func reserveMongoRunnerCommand(t *testing.T, store *Store, in storage.RunnerDispatchReservation) (storage.RunnerDispatchRef, *storage.Dispatch) {
	t.Helper()
	result, err := store.ReserveRunnerDispatch(t.Context(), in)
	if err != nil || result == nil {
		t.Fatalf("could not reserve the Runner attempt: %v", err)
	}
	return storage.RunnerDispatchRef{ProjectKey: in.ProjectKey, RequestID: in.RequestID}, result
}

func claimMongoRunnerCommand(t *testing.T, store *Store, ref storage.RunnerDispatchRef, binding storage.DispatchBinding) storage.RunnerDispatchWork {
	t.Helper()
	work, err := store.ClaimRunnerDispatch(t.Context(), binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" {
		t.Fatalf("could not take the Runner outbox lease: %v", err)
	}
	return work
}

func finishMongoRunnerCommand(t *testing.T, store *Store, ref storage.RunnerDispatchRef, claim, run, status string) storage.Dispatch {
	t.Helper()
	result, err := store.ObserveRunnerDispatch(t.Context(), ref, claim, storage.RunnerObservation{RunID: run, Status: status, Evidence: "Fixture observation"})
	if err != nil || result.Status != status || !result.Terminal() {
		t.Fatalf("could not settle Runner dispatch: %+v (%v)", result, err)
	}
	return result
}
