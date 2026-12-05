// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

// TestScyllaRunnerProgressConfirmsOnlyCurrentPublication distinguishes identical observations from different polls.
func TestScyllaRunnerProgressConfirmsOnlyCurrentPublication(t *testing.T) {
	db, writer, project, _ := runtimeFixture(t)
	ctx := t.Context()
	ref, work := claimRunnerProgressFixture(t, writer, project)
	peer := &TenantStore{db: db}
	db.loseCASReply = true
	if observed, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, storage.RunnerObservation{Status: "unresolved"}); err != nil || observed.Status != "unresolved" || observed.Key != work.Dispatch.Key {
		t.Fatalf("could not reconcile committed unresolved observation: %v", err)
	}
	access := storage.TaskAccess{ProjectKey: project, TaskID: work.Dispatch.TaskID, Credential: testOwnerBearer}
	before, err := peer.ReadRuntimeTask(ctx, access)
	if err != nil || before.LeaseUntil == nil {
		t.Fatalf("fixture task has no lease: %v", err)
	}
	db.leaseNow = before.LeaseUntil.Add(-storage.DefaultTaskLease + 2*time.Second)
	running := storage.RunnerObservation{Status: "running", RunID: "same-run"}
	db.loseCASReply = true
	if observed, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running); err != nil || observed.RunID != running.RunID || observed.Status != running.Status {
		t.Fatalf("could not reconcile committed running observation: %v", err)
	}
	held, err := peer.ReadRuntimeTask(ctx, access)
	if err != nil || held.LeaseUntil == nil || !held.LeaseUntil.After(*before.LeaseUntil) {
		t.Fatalf("committed heartbeat did not extend the task lease: %v", err)
	}
	db.leaseNow = db.leaseNow.Add(time.Second)
	db.failBeforeCAS = true
	result, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if result.TaskID != "" {
		t.Fatal("an earlier poll proved an uncommitted observation")
	}
	current, err := peer.ReadRuntimeTask(ctx, access)
	if err != nil || current.LeaseUntil == nil || !current.LeaseUntil.Equal(*held.LeaseUntil) {
		t.Fatalf("failed poll changed the previously confirmed lease: %v", err)
	}
}

// claimRunnerProgressFixture reserves and claims the outbox for one automatic dispatch.
func claimRunnerProgressFixture(t *testing.T, writer *TenantStore, project storage.ProjectKey) (storage.RunnerDispatchRef, storage.RunnerDispatchWork) {
	t.Helper()
	ctx := t.Context()
	binding, _ := createScyllaRunnerPolicyFixture(t, writer, project)
	createLeaseTask(t, writer, project)
	jobs, err := writer.AutomaticRunnerWork(ctx, project.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("could not discover automatic work: %v", err)
	}
	ref, err := writer.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	if err != nil || ref.RequestID == "" {
		t.Fatalf("could not reserve automatic work: %v", err)
	}
	work, err := writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" || !work.CanAdvance {
		t.Fatalf("could not claim automatic work: %v", err)
	}
	return ref, work
}
