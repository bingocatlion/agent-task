//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"testing"

	"mantis.local/mantis/hub/storage"
)

// TestLiveScyllaTenantReconcilesRunnerProgressAfterHeadAdvances exercises a lost response for both progress states.
func TestLiveScyllaTenantReconcilesRunnerProgressAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	ref, work := claimRunnerProgressFixture(t, writer, project)
	ctx := t.Context()
	cursor := liveProjectCursor(t, peer, project)
	access := storage.TaskAccess{ProjectKey: project, TaskID: work.Dispatch.TaskID, Credential: testOwnerBearer}
	initial, err := peer.ReadRuntimeTask(ctx, access)
	if err != nil || initial.LeaseUntil == nil {
		t.Fatalf("the Runner task has no initial lease: %v", err)
	}
	for _, obs := range []storage.RunnerObservation{
		{Status: "unresolved"},
		{Status: "running", RunID: "fixture-verified-run"},
	} {
		var peerHead tenantHead
		faults.interruptResult = func() error {
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "after-"+obs.Status)); err != nil {
				t.Fatal(err)
			}
			peerHead, err = faults.readHead(ctx, project.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
		observed, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, obs)
		if err != nil || observed.Status != obs.Status || observed.RunID != obs.RunID || observed.Key != work.Dispatch.Key {
			t.Fatalf("could not recover %s from the current root: %v", obs.Status, err)
		}
		if head, err := faults.readHead(ctx, project.Tenant); err != nil || !sameTenantHeadPosition(head, peerHead) {
			t.Fatalf("observation reconciliation published another root: %v", err)
		}
	}
	current, err := peer.ReadRuntimeTask(ctx, access)
	if err != nil || current.LeaseUntil == nil || !current.LeaseUntil.After(*initial.LeaseUntil) || current.Generation != initial.Generation {
		t.Fatalf("progress did not renew the original task generation: %v", err)
	}
	if liveProjectCursor(t, peer, project) != cursor {
		t.Fatal("progress reconciliation appended a project event")
	}

	running := storage.RunnerObservation{Status: "running", RunID: "fixture-verified-run"}
	faults.interruptResult = func() error {
		if observed, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running); err != nil || observed.RunID != running.RunID {
			t.Fatalf("peer failed to commit the newer poll of the same run: %v", err)
		}
		return context.DeadlineExceeded
	}
	old, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if old.TaskID != "" {
		t.Fatal("the newer identical poll was mistaken for the original publication")
	}

	terminal := storage.RunnerObservation{Status: "succeeded", RunID: running.RunID, Evidence: "Fixture report"}
	settled, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, terminal)
	if err != nil || !settled.Terminal() || settled.Key != work.Dispatch.Key {
		t.Fatalf("peer could not settle the original dispatch: %v", err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil || len(page.Items) != 1 || page.Items[0].Kind != "task_handoff" || page.Items[0].TaskID != work.Dispatch.TaskID {
		t.Fatalf("expected one review submission for the original task: %+v, %v", page, err)
	}
}
