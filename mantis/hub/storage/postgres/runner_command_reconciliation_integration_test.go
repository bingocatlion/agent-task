// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyPostgresRunnerCommandReadback(t *testing.T, writer, peer *Schema, tenant, owner string) {
	t.Helper()
	t.Run("binding retains its first version after another update", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresRunnerReadback(t, writer, tenant, owner, "runner-binding-receipt")
		input := fixture.bindingInput()
		apply := func(s *Schema, pool transactionStarter) (storage.DispatchBinding, error) {
			return s.putRunnerBindingOn(ctx, pool, fixture.key, owner, input)
		}
		_, err := apply(writer, runnerCommitLoss{transactionStarter: writer.pool})
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		fixture.assertEvents(t, peer, "dispatch_binding_updated", 0)
		original := recoverPostgresCommand(t, writer, peer, apply, func(storage.DispatchBinding) {
			next := input
			next.RunnerID, next.RequestID = "updated-runner", "binding-next"
			fixture.putBinding(t, peer, next)
		})
		current, err := peer.ReadRunnerTaskDispatch(ctx, fixture.workerAccess())
		if err != nil || len(current.Targets) != 1 || current.Targets[0].Version != 2 || current.Targets[0].RunnerID != "updated-runner" ||
			original.ID != current.Targets[0].ID || original.Version != 1 || original.RunnerID != input.RunnerID {
			t.Fatalf("original binding recovery changed the later version: %+v (%v)", current.Targets, err)
		}
		input.RunnerID = "different-input"
		_, err = apply(peer, peer.pool)
		assertPostgresReviewFault(t, err, "CONFLICT")
		fixture.assertEvents(t, peer, "dispatch_binding_updated", 2)
	})

	t.Run("automatic policy stays disabled after recovery", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresRunnerReadback(t, writer, tenant, owner, "runner-policy-receipt")
		binding := fixture.putBinding(t, writer, fixture.bindingInput())
		input := storage.AutoDispatchPolicy{BindingID: binding.ID, AgentID: fixture.key.Project, Enabled: true, RequestID: "policy-first"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.AutoDispatchPolicy, error) {
			return s.putRunnerAutoPolicyOn(ctx, pool, fixture.key, owner, input)
		}, func(storage.AutoDispatchPolicy) {
			if _, err := peer.PutRunnerAutoPolicy(ctx, fixture.key, owner, storage.AutoDispatchPolicy{RequestID: "policy-disable"}); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRunnerAutoPolicy(ctx, fixture.key, owner)
		if err != nil || !original.Enabled || original.BindingVersion != binding.Version || current.Enabled || current.BindingID != binding.ID {
			t.Fatalf("policy recovery changed the disabled policy: %+v (%v)", current, err)
		}
		fixture.assertEvents(t, peer, "dispatch_auto_enabled", 1)
		fixture.assertEvents(t, peer, "dispatch_auto_disabled", 1)
	})

	t.Run("manual reservation recovers the original dispatch key", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresRunnerReadback(t, writer, tenant, owner, "runner-reserve-receipt")
		binding := fixture.putBinding(t, writer, fixture.bindingInput())
		input := fixture.reservation(binding, fixture.worker, "reserve-first")
		apply := func(s *Schema, pool transactionStarter) (*storage.Dispatch, error) {
			return s.reserveRunnerDispatchOn(ctx, pool, input)
		}
		out, err := apply(writer, runnerCommitLoss{transactionStarter: writer.pool})
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		current, readErr := peer.ReadRuntimeTask(ctx, fixture.workerAccess())
		pending, pendingErr := peer.PendingRunnerDispatches(ctx, tenant, binding.BaseURL)
		if out != nil || readErr != nil || pendingErr != nil || current.Attempt != 0 || current.Status != "todo" || len(pending) != 0 {
			t.Fatalf("rejected reservation left task or outbox changes: %+v, %v, %v", current, readErr, pendingErr)
		}
		original := recoverPostgresCommand(t, writer, peer, apply, func(*storage.Dispatch) {
			next := fixture.bindingInput()
			next.Enabled, next.RequestID = false, "binding-disable"
			fixture.putBinding(t, peer, next)
		})
		ref := storage.RunnerDispatchRef{ProjectKey: fixture.key, RequestID: input.RequestID}
		work := fixture.claim(t, peer, ref, binding)
		if original == nil || original.Start || !original.KeyedCreation() || original.Attempt != 1 || original.Key != work.Dispatch.Key {
			t.Fatalf("reservation did not recover the original outbox entry: %+v", original)
		}
		allowed, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
		if err != nil || allowed {
			t.Fatalf("disabled binding granted a new upstream start: %t (%v)", allowed, err)
		}
		t.Run("replay while a peer holds the project writer", func(t *testing.T) {
			unlock := holdProjectDuringLeaseReadback(t, writer, fixture.key)
			defer unlock()
			limited, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			current, err := peer.ReserveRunnerDispatch(limited, input)
			if err != nil || !reflect.DeepEqual(current, original) {
				t.Fatalf("project lock prevented the original Runner reservation: %+v (%v)", current, err)
			}
			changed := input
			changed.BindingVersion++
			_, err = peer.ReserveRunnerDispatch(limited, changed)
			assertPostgresReviewFault(t, err, "CONFLICT")
		})
		fixture.assertEvents(t, peer, "task_claimed", 1)
	})

	t.Run("empty manual reservation never consumes later work", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresRunnerReadback(t, writer, tenant, owner, "runner-empty-receipt")
		binding := fixture.putBinding(t, writer, fixture.bindingInput())
		input := fixture.reservation(binding, fixture.worker, "empty-first")
		input.TaskID, input.Labels = "", []string{"later"}
		apply := func(s *Schema, pool transactionStarter) (*storage.Dispatch, error) {
			return s.reserveRunnerDispatchOn(ctx, pool, input)
		}
		_, err := apply(writer, runnerCommitLoss{transactionStarter: writer.pool})
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		var taskID string
		original := recoverPostgresCommand(t, writer, peer, apply, func(*storage.Dispatch) {
			draft := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: fixture.key, Credential: owner},
				RequestID: "later-task", InputSHA256: credentialDigest("later-task"), Drafts: []storage.RuntimeTaskDraft{{Ref: "later", Title: "Late task", Labels: []string{"later"}}}}
			tasks, err := peer.CreateRuntimeTasks(ctx, draft)
			if err != nil || len(tasks) != 1 {
				t.Fatalf("create late task: %v", err)
			}
			taskID = tasks[0].ID
		})
		t.Run("empty reply is recoverable under the project writer", func(t *testing.T) {
			unlock := holdProjectDuringLeaseReadback(t, writer, fixture.key)
			defer unlock()
			limited, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if current, err := peer.ReserveRunnerDispatch(limited, input); original != nil || current != nil || err != nil {
				t.Fatalf("project lock prevented the original empty result: %+v (%v)", current, err)
			}
			fresh := input
			fresh.RequestID = "next-selection"
			blocked, stop := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer stop()
			if current, err := peer.ReserveRunnerDispatch(blocked, fresh); current != nil || err == nil {
				t.Fatalf("a fresh request acquired a task without the project writer: %+v (%v)", current, err)
			}
		})
		fixture.assertEvents(t, peer, "task_claimed", 0)
		input.BindingVersion++
		_, err = apply(peer, peer.pool)
		assertPostgresReviewFault(t, err, "CONFLICT")
		input.BindingVersion, input.RequestID = binding.Version, "next-selection"
		if dispatched, err := apply(peer, peer.pool); err != nil || dispatched == nil || dispatched.TaskID != taskID || dispatched.Attempt != 1 {
			t.Fatalf("new request did not reserve the later task: %+v (%v)", dispatched, err)
		}
		ref := storage.RunnerDispatchRef{ProjectKey: fixture.key, RequestID: input.RequestID}
		work := fixture.claim(t, peer, ref, binding)
		fixture.finish(t, peer, ref, work, "later-fixture-run", "succeeded")
	})

	t.Run("replacement binding invalidates an old start grant", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresRunnerReadback(t, writer, tenant, owner, "runner-binding-start")
		binding := fixture.putBinding(t, writer, fixture.bindingInput())
		ref, _ := fixture.reserve(t, writer, binding, fixture.worker, "reserve-first")
		work := fixture.claim(t, peer, ref, binding)
		allowed, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
		if err != nil || !allowed {
			t.Fatalf("initial enabled binding did not authorize creation: %t (%v)", allowed, err)
		}
		next := fixture.bindingInput()
		next.RunnerID, next.RequestID = "different-runner", "replace-binding"
		fixture.putBinding(t, peer, next)
		allowed, err = writer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
		if err != nil || allowed {
			t.Fatalf("superseded binding authorized creation: %t (%v)", allowed, err)
		}
	})

	t.Run("cancellation recovers the original intent after settlement", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresRunnerReadback(t, writer, tenant, owner, "runner-cancel-receipt")
		binding := fixture.putBinding(t, writer, fixture.bindingInput())
		ref, first := fixture.reserve(t, writer, binding, fixture.worker, "reserve-first")
		work := fixture.claim(t, peer, ref, binding)
		in := storage.RunnerControlCommand{Project: fixture.key.Project, RequestID: ref.RequestID, Action: "cancel", ControlRequestID: "cancel-first"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.Dispatch, error) {
			return s.beginRunnerControlOn(ctx, pool, ref, owner, binding.BaseURL, true, in, in.ControlRequestID)
		}, func(storage.Dispatch) { fixture.finish(t, peer, ref, work, "first-run", "cancelled") })
		if !original.CancelRequested || original.Terminal() || original.Key != first.Key {
			t.Fatalf("original intent was not recovered: %+v", original)
		}
		fixture.assertEvents(t, peer, "dispatch_cancel_requested", 1)
		t.Run("preflight reads the original receipt while the project writer holds the lock", func(t *testing.T) {
			// given
			blocker, err := writer.pool.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = blocker.Rollback(t.Context()) }()
			if _, _, err := lockTaskProject(t.Context(), blocker, fixture.key); err != nil {
				t.Fatal(err)
			}

			// when the peer queries a persisted result or a new control ID
			missing := in
			missing.ControlRequestID = "new-control-during-write"
			for _, tc := range []struct {
				input storage.RunnerControlCommand
				want  storage.Dispatch
				found bool
			}{{in, original, true}, {missing, storage.Dispatch{}, false}} {
				limited, cancel := context.WithTimeout(t.Context(), time.Second)
				out, found, err := peer.ReadRunnerControlReceipt(limited, tenant, owner, tc.input)
				cancel()

				// then
				if err != nil || found != tc.found || !reflect.DeepEqual(out, tc.want) {
					t.Errorf("control query while project is locked, id=%s: found=%t, dispatch=%+v (%v)",
						tc.input.ControlRequestID, found, out, err)
				}
			}
			limited, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, found, err := peer.ReadRunnerControlReceipt(limited, tenant, fixture.worker, in)
			assertPostgresReviewFault(t, err, "FORBIDDEN")
			if found {
				t.Fatal("the worker received the Owner's cancellation receipt")
			}
		})
	})

	for _, action := range []string{"release", "retry"} {
		t.Run(action+" preserves the later successful attempt", func(t *testing.T) {
			ctx := t.Context()
			fixture := newPostgresRunnerReadback(t, writer, tenant, owner, "runner-"+action+"-receipt")
			binding := fixture.putBinding(t, writer, fixture.bindingInput())
			ref, first := fixture.reserve(t, writer, binding, fixture.worker, "reserve-first")
			work := fixture.claim(t, peer, ref, binding)
			rotation, err := peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: tenant, Project: fixture.key.Project,
				AgentID: fixture.key.Project, OwnerCredential: owner, NewCredential: "postgres-fixture-replacement-" + action, Lifetime: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			settled := fixture.finish(t, peer, ref, work, "first-run", "cancelled")
			if !settled.ReleasePending {
				t.Fatal("revoked authority should leave work occupied")
			}
			if action == "retry" {
				settled, err = peer.ApplySettledRunnerControl(ctx, ref, owner, "release", settled)
				if err != nil {
					t.Fatal(err)
				}
			}
			in := storage.RunnerControlCommand{Project: fixture.key.Project, RequestID: ref.RequestID, Action: action, ControlRequestID: action + "-first"}
			original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.Dispatch, error) {
				return s.applySettledRunnerControlOn(ctx, pool, tenant, owner, in, settled)
			}, func(confirmed storage.Dispatch) {
				if action == "release" {
					if _, err := peer.ApplySettledRunnerControl(ctx, ref, owner, "retry", confirmed); err != nil {
						t.Fatal(err)
					}
				}
				nextRef, next := fixture.reserve(t, peer, binding, rotation.Token, "reserve-second")
				if next.Attempt != 2 || next.Key == first.Key {
					t.Fatalf("second reservation reused the first attempt: %+v", next)
				}
				nextWork := fixture.claim(t, peer, nextRef, binding)
				fixture.finish(t, peer, nextRef, nextWork, "second-run", "succeeded")
			})
			current, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: fixture.key, TaskID: fixture.task, Credential: owner})
			if err != nil || current.Status != "review" || current.Revision != 1 || current.Attempt != 2 ||
				original.Key != first.Key || original.Attempt != 1 || original.ReleasePending {
				t.Fatalf("recovery changed the newer execution: %+v (%v)", current, err)
			}
			fixture.assertEvents(t, peer, "dispatch_occupancy_released", 1)
			fixture.assertEvents(t, peer, "dispatch_retry_enabled", 1)
			fixture.assertEvents(t, peer, "task_handoff", 1)
		})
	}
}

func recoverPostgresCommand[T any](t *testing.T, writer, peer *Schema,
	apply func(*Schema, transactionStarter) (T, error), advance func(T),
) T {
	t.Helper()
	var original T
	got, err := apply(writer, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		var err error
		original, err = apply(peer, peer.pool)
		if err != nil {
			t.Fatalf("peer could not read the committed command: %v", err)
		}
		advance(original)
	}})
	if err != nil || !reflect.DeepEqual(got, original) {
		t.Fatalf("lost command reply did not recover the original result: %v", err)
	}
	return got
}

type postgresRunnerReadbackFixture struct {
	key          storage.ProjectKey
	task, worker string
	owner        string
}

func newPostgresRunnerReadback(t *testing.T, s *Schema, tenant, owner, project string) postgresRunnerReadbackFixture {
	t.Helper()
	ctx := t.Context()
	key := storage.ProjectKey{Tenant: tenant, Project: project}
	if _, err := s.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	worker := "postgres-runner-reconciliation-" + project
	if _, _, err := s.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, ID: project,
		Name: project, Scope: "write", OwnerCredential: owner, Credential: worker}); err != nil {
		t.Fatal(err)
	}
	batch := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: owner},
		RequestID: "setup-task", InputSHA256: credentialDigest(project), Drafts: []storage.RuntimeTaskDraft{{Ref: "task", Title: "Runner verification"}}}
	tasks, err := s.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("create Runner fixture task: %v", err)
	}
	return postgresRunnerReadbackFixture{key: key, task: tasks[0].ID, worker: worker, owner: owner}
}

func (f postgresRunnerReadbackFixture) workerAccess() storage.TaskAccess {
	return storage.TaskAccess{ProjectKey: f.key, TaskID: f.task, Credential: f.worker}
}

func (f postgresRunnerReadbackFixture) bindingInput() storage.DispatchBinding {
	return storage.DispatchBinding{Project: f.key.Project, BaseURL: "http://127.0.0.1:7413", PlatformProject: "platform", WorkflowID: "verify",
		RunnerID: "first-runner", Enabled: true, RequestID: "binding-first"}
}

func (f postgresRunnerReadbackFixture) putBinding(t *testing.T, s *Schema, in storage.DispatchBinding) storage.DispatchBinding {
	t.Helper()
	binding, err := s.PutRunnerBinding(t.Context(), f.key, f.owner, in)
	if err != nil {
		t.Fatal(err)
	}
	return binding
}

func (f postgresRunnerReadbackFixture) reservation(binding storage.DispatchBinding, credential, request string) storage.RunnerDispatchReservation {
	return storage.RunnerDispatchReservation{TaskClaimCommand: storage.TaskClaimCommand{
		ProjectKey: f.key, TaskID: f.task, RequestID: request, Credential: credential}, BindingID: binding.ID, BindingVersion: binding.Version,
		BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID}
}

func (f postgresRunnerReadbackFixture) reserve(t *testing.T, s *Schema, binding storage.DispatchBinding, credential, request string) (storage.RunnerDispatchRef, *storage.Dispatch) {
	t.Helper()
	result, err := s.ReserveRunnerDispatch(t.Context(), f.reservation(binding, credential, request))
	if err != nil || result == nil {
		t.Fatalf("could not reserve the fixture: %v", err)
	}
	return storage.RunnerDispatchRef{ProjectKey: f.key, RequestID: request}, result
}

func (f postgresRunnerReadbackFixture) claim(t *testing.T, s *Schema, ref storage.RunnerDispatchRef, binding storage.DispatchBinding) storage.RunnerDispatchWork {
	t.Helper()
	work, err := s.ClaimRunnerDispatch(t.Context(), binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" {
		t.Fatalf("could not claim the Runner outbox entry: %v", err)
	}
	return work
}

func (f postgresRunnerReadbackFixture) finish(t *testing.T, s *Schema, ref storage.RunnerDispatchRef, work storage.RunnerDispatchWork, run, status string) storage.Dispatch {
	t.Helper()
	result, err := s.ObserveRunnerDispatch(t.Context(), ref, work.ClaimID, storage.RunnerObservation{RunID: run, Status: status, Evidence: "Fixture observation"})
	if err != nil || result.Status != status || !result.Terminal() {
		t.Fatalf("could not settle Runner dispatch: %+v (%v)", result, err)
	}
	return result
}

func (f postgresRunnerReadbackFixture) assertEvents(t *testing.T, s *Schema, kind string, want int) {
	t.Helper()
	var events int
	err := s.pool.QueryRow(t.Context(), `SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND kind=$3`,
		f.key.Tenant, f.key.Project, kind).Scan(&events)
	if err != nil || events != want {
		t.Fatalf("expected %d %s events, got %d (%v)", want, kind, events, err)
	}
}
