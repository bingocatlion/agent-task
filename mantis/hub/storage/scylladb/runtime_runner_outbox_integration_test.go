//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesOutboxClaimAndReleaseAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	binding, _ := createScyllaRunnerPolicyFixture(t, writer, project)
	ctx := t.Context()
	advance := func(label string) {
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, label)); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("same claim and later release", func(t *testing.T) {
		ref := reserveOutboxWorkFixture(t, writer, project, binding, "outbox-claims")
		cursor := liveProjectCursor(t, peer, project)
		faults.failBefore = context.DeadlineExceeded
		lost, err := writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
		if !errors.Is(err, ErrCommitUnknown) || lost.ClaimID != "" {
			t.Fatalf("uncommitted claim returned a usable lease: %v", err)
		}
		if pending, err := peer.PendingRunnerDispatches(ctx, project.Tenant, binding.BaseURL); err != nil || len(pending) != 1 || pending[0] != ref {
			t.Fatalf("a failed claim removed the dispatch from the pending queue: %v", err)
		}
		faults.interruptResult = func() error {
			advance("after-original-worker-claim")
			return context.DeadlineExceeded
		}
		first, err := writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
		if err != nil || first.ClaimID == "" || !first.CanAdvance {
			t.Fatalf("could not recover the original active claim after head advancement: %v", err)
		}
		if duplicate, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref); err != nil || duplicate.ClaimID != "" || !duplicate.Dispatch.Reconciling {
			t.Fatalf("another worker acquired the live claim: %v", err)
		}
		var second storage.RunnerDispatchWork
		faults.interruptResult = func() error {
			advance("after-original-worker-release")
			var err error
			second, err = peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
			if err != nil || second.ClaimID == "" || second.ClaimID == first.ClaimID || second.Dispatch.Key != first.Dispatch.Key {
				t.Fatalf("peer could not take over the same dispatch after release: %v", err)
			}
			return context.DeadlineExceeded
		}
		if err := writer.ReleaseRunnerDispatch(ctx, ref, first.ClaimID); err != nil {
			t.Fatalf("could not prove that the original claim was released: %v", err)
		}
		if allowed, err := writer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, first.ClaimID); err != nil || allowed {
			t.Fatalf("the released claim can still start work: %t (%v)", allowed, err)
		}
		if err := writer.ReleaseRunnerDispatch(ctx, ref, first.ClaimID); err != nil {
			t.Fatal(err)
		}
		if allowed, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, second.ClaimID); err != nil || !allowed {
			t.Fatalf("the old release disturbed the new claim: %t (%v)", allowed, err)
		}
		observation := storage.RunnerObservation{RunID: "outbox-response-run", Status: "succeeded", Evidence: "Fixture Runner result"}
		_, err = writer.ObserveRunnerDispatch(ctx, ref, first.ClaimID, observation)
		assertRuntimeFault(t, err, "LEASE_LOST")
		if result, err := peer.ObserveRunnerDispatch(ctx, ref, second.ClaimID, observation); err != nil || result.Status != "succeeded" {
			t.Fatalf("replacement worker could not submit the result: %v", err)
		}
		page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
		if err != nil || page.Next != cursor+1 || len(page.Items) != 1 || page.Items[0].Kind != "task_handoff" {
			t.Fatalf("outbox recovery did not preserve one original review submission: %+v (%v)", page, err)
		}
	})

	t.Run("cancelled claim reply leaves work available to the peer", func(t *testing.T) {
		ref := reserveOutboxWorkFixture(t, writer, project, binding, "cancelled-claim-reply")
		claimCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		faults.interruptResult = func() error {
			cancel()
			return context.DeadlineExceeded
		}
		unknown, err := writer.ClaimRunnerDispatch(claimCtx, binding.BaseURL, ref)
		if !errors.Is(err, ErrCommitUnknown) || unknown.ClaimID != "" || unknown.CanAdvance {
			t.Fatalf("cancelled claim returned executable work: %+v (%v)", unknown, err)
		}
		work, err := peer.ClaimRunnerDispatch(t.Context(), binding.BaseURL, ref)
		if err != nil || work.ClaimID == "" || !work.CanAdvance {
			t.Fatalf("peer could not take over the cancelled claim before expiry: %+v (%v)", work, err)
		}
		if err := peer.ReleaseRunnerDispatch(t.Context(), ref, work.ClaimID); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("cancelled snapshot read leaves work available to the peer", func(t *testing.T) {
		ref := reserveOutboxWorkFixture(t, writer, project, binding, "cancelled-claim-snapshot")
		claimCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		recoveryRead := false
		faults.interruptResult = func() error {
			// A peer advances the published head before the lost CAS reply.
			advance("after-worker-claim-before-snapshot")
			faults.afterHeadRead = func(readCtx context.Context, _ tenantHead) {
				// The CAS's local reply check uses its deadline context. The
				// later command reconciliation starts with the original context.
				if readCtx == claimCtx {
					faults.afterHeadRead = nil
					recoveryRead = true
					cancel()
				}
			}
			return context.DeadlineExceeded
		}
		defer func() { faults.afterHeadRead = nil }()
		unknown, err := writer.ClaimRunnerDispatch(claimCtx, binding.BaseURL, ref)
		if !recoveryRead {
			t.Fatal("did not cancel after the reconciliation head read")
		}
		if !errors.Is(err, ErrCommitUnknown) || unknown.ClaimID != "" || unknown.CanAdvance {
			t.Fatalf("cancelled snapshot returned executable work: %+v (%v)", unknown, err)
		}
		work, err := peer.ClaimRunnerDispatch(t.Context(), binding.BaseURL, ref)
		if err != nil || work.ClaimID == "" || !work.CanAdvance {
			t.Fatalf("peer could not take over after the ScyllaDB snapshot was cancelled: %+v (%v)", work, err)
		}
		if err := peer.ReleaseRunnerDispatch(t.Context(), ref, work.ClaimID); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("cancellation before claim recovery", func(t *testing.T) {
		ref := reserveOutboxWorkFixture(t, writer, project, binding, "cancel-before-worker-reply")
		faults.interruptResult = func() error {
			cancel := storage.RunnerControlCommand{Project: project.Project, RequestID: ref.RequestID, Action: "cancel", ControlRequestID: "cancel-during-outbox-claim"}
			if out, err := peer.RequestRunnerCancellationWithReceipt(ctx, project.Tenant, testOwnerBearer, binding.BaseURL, cancel); err != nil || !out.CancelRequested {
				t.Fatalf("could not request cancellation before the original claim response: %v", err)
			}
			return context.DeadlineExceeded
		}
		work, err := writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
		if err != nil || work.ClaimID == "" || work.CanAdvance || !work.Dispatch.CancelRequested {
			t.Fatalf("recovery did not return the original live claim with the latest cancellation: %v", err)
		}
		if allowed, err := writer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID); err != nil || allowed {
			t.Fatalf("a recovered cancellation claim can start work: %t (%v)", allowed, err)
		}
	})

	t.Run("expired claim replaced before original response", func(t *testing.T) {
		ref := reserveOutboxWorkFixture(t, writer, project, binding, "superseded-worker-claim")
		var replacement storage.RunnerDispatchWork
		faults.interruptResult = func() error {
			_, err := runRuntimeMutation(ctx, peer, ref.Tenant, func(tx *runtimeMutation) (bool, error) {
				row, err := requireRunnerDispatch(ctx, tx.snapshot, ref)
				if err != nil {
					return false, err
				}
				at, err := leaseTime(ctx, tx.snapshot)
				if err != nil {
					return false, err
				}
				// Shorten only the fixture's persisted claim to exercise native clock and takeover.
				row.WorkUntil = at.Add(-time.Second)
				return true, tx.put(runnerDispatchKey(ref), row)
			})
			if err != nil {
				t.Fatal(err)
			}
			replacement, err = peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
			if err != nil || replacement.ClaimID == "" {
				t.Fatalf("replacement worker could not take over the expired claim: %v", err)
			}
			return context.DeadlineExceeded
		}
		old, err := writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
		if !errors.Is(err, ErrCommitUnknown) || old.ClaimID != "" || old.CanAdvance {
			t.Fatalf("reconciliation disclosed the expired claim: %v", err)
		}
		if allowed, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, replacement.ClaimID); err != nil || !allowed {
			t.Fatalf("reconciliation removed the replacement authority: %t (%v)", allowed, err)
		}
	})
	t.Log("Outbox claim and release reconciled across newer heads; cancelled and superseded claims cannot start work")
}
