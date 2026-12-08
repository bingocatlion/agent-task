// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaRunnerPreservesExpiredOccupationAndFencesAnOldOutboxClaim(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	first, peer := &TenantStore{db: db}, &TenantStore{db: db}
	key, _ := setupRuntimeFixture(t, first)
	rows, err := first.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, "runner-task"))
	if err != nil || len(rows) != 1 {
		t.Fatalf("create Runner fixture: %v", err)
	}
	task := rows[0]
	input := storage.DispatchBinding{Project: key.Project, BaseURL: "http://127.0.0.1:7412", PlatformProject: "platform", WorkflowID: "workflow", RunnerID: "runner", Enabled: true}
	binding, err := first.PutRunnerBinding(ctx, key, testOwnerBearer, input)
	if err != nil {
		t.Fatal(err)
	}
	reservation := storage.RunnerDispatchReservation{TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: key, TaskID: task.ID,
		Credential: testAgentBearer, RequestID: "original-run"}, BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject,
		WorkflowID: binding.WorkflowID, BindingID: binding.ID, BindingVersion: binding.Version}
	ref := storage.RunnerDispatchRef{ProjectKey: key, RequestID: reservation.RequestID}
	dispatch, err := first.ReserveRunnerDispatch(ctx, reservation)
	if err != nil || dispatch == nil || !dispatch.Start || !dispatch.KeyedCreation() {
		t.Fatalf("reserve Runner task: %v", err)
	}
	suffix := strings.TrimPrefix(dispatch.Key, storage.KeyedDispatchPrefix)
	if key, err := hex.DecodeString(suffix); err != nil || len(key) != 32 || suffix != strings.ToLower(suffix) {
		t.Fatal("reservation did not use a platform-compatible key")
	}
	replay, err := peer.ReserveRunnerDispatch(ctx, reservation)
	if err != nil || replay.Key != dispatch.Key || replay.Start || replay.Attempt != dispatch.Attempt {
		t.Fatalf("reservation replay did not retain the original key and attempt: %v", err)
	}
	work, err := first.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" || !work.CanAdvance {
		t.Fatalf("first Runner worker: %+v, %v", work, err)
	}
	if other, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref); err != nil || other.ClaimID != "" || !other.Dispatch.Reconciling {
		t.Fatalf("a second worker received an overlapping processing lease: %+v, %v", other, err)
	}
	if start, err := first.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID); err != nil || !start {
		t.Fatalf("active worker could not start verified work: %t, %v", start, err)
	}
	input.Enabled = false
	if _, err := peer.PutRunnerBinding(ctx, key, testOwnerBearer, input); err != nil {
		t.Fatal(err)
	}
	if start, err := first.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID); err != nil || start {
		t.Fatalf("old binding version allowed a new run: %t, %v", start, err)
	}
	access := storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testOwnerBearer}
	held, err := peer.ReadRuntimeTask(ctx, access)
	if err != nil || held.LeaseUntil == nil {
		t.Fatalf("read occupied task: %v", err)
	}
	db.memoryTenantBackend.leaseNow = held.LeaseUntil.Add(time.Minute)
	if count, err := peer.Reap(ctx, key, 64); err != nil || count != 0 {
		t.Fatalf("reaper cleared unsettled Runner occupancy: %d, %v", count, err)
	}
	_, err = peer.ReleaseRuntimeTask(ctx, storage.RuntimeTaskRelease{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: access,
		LeaseGeneration: held.Generation}, ExpectedVersion: held.Version, Reason: "force release", RequestID: "early-release", InputSHA256: strings.Repeat("d", 64)})
	assertRuntimeFault(t, err, "NOT_CLAIMABLE")
	other, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || other.ClaimID == "" || other.CanAdvance || other.ClaimID == work.ClaimID {
		t.Fatalf("expired reservation did not permit reconciliation alone: %+v, %v", other, err)
	}
	result := storage.RunnerObservation{RunID: "verified-run", Status: "failed", Evidence: "Native Runner evidence"}
	_, err = first.ObserveRunnerDispatch(ctx, ref, work.ClaimID, result)
	assertRuntimeFault(t, err, "LEASE_LOST")
	terminal, err := peer.ObserveRunnerDispatch(ctx, ref, other.ClaimID, result)
	if err != nil || !terminal.ReleasePending || terminal.Status != "failed" {
		t.Fatalf("late result did not retain occupation: %+v, %v", terminal, err)
	}
	wrong := terminal
	wrong.RunID = "different-run"
	_, err = first.ApplySettledRunnerControl(ctx, ref, testOwnerBearer, "release", wrong)
	assertRuntimeFault(t, err, "CONFLICT")
	released, err := first.ApplySettledRunnerControl(ctx, ref, testOwnerBearer, "release", terminal)
	if err != nil || released.ReleasePending {
		t.Fatalf("release matching settled Runner result: %+v, %v", released, err)
	}
	if _, err := peer.ApplySettledRunnerControl(ctx, ref, testOwnerBearer, "retry", released); err != nil {
		t.Fatal(err)
	}
	replayed, err := first.ObserveRunnerDispatch(ctx, ref, other.ClaimID, result)
	if err != nil || !reflect.DeepEqual(replayed, terminal) {
		t.Fatalf("terminal replay changed the original release_pending from %t to %t: %v", terminal.ReleasePending, replayed.ReleasePending, err)
	}
	ready, err := peer.ReadRuntimeTask(ctx, access)
	if err != nil || ready.Status != "todo" || ready.RunnerRequest != "" || ready.RunnerRetry || ready.Generation != held.Generation {
		t.Fatalf("retry lost the task attempt or left occupation: %+v, %v", ready, err)
	}
	freeze := beginRunnerArchiveFixture(t, peer, key.Tenant)
	archive, err := peer.ExportFrozenTenantArchive(ctx, freeze)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(projection.Unmapped) != 0 || len(projection.Runner.Dispatches) != 1 ||
		projection.Runner.Dispatches[0].Key != dispatch.Key || projection.Runner.Dispatches[0].LeaseGeneration != held.Generation {
		t.Fatalf("cross-engine planning did not preserve the Runner history: %v, %v", projection.Unmapped, err)
	}
	digest := sha256.Sum256([]byte(result.Evidence))
	if proof := projection.Runner.Dispatches[0].ResultEvidenceSHA256; proof != hex.EncodeToString(digest[:]) {
		t.Fatalf("archive omitted the verified ScyllaDB Runner result digest: %q", proof)
	}
	archived := projection.Runner.Dispatches[0]
	response, err := storage.RestoreRunnerTerminalReceipt(archived.Dispatch, storage.Receipt{
		Fingerprint: archived.ResultEvidenceSHA256, Body: archived.TerminalResponse,
	})
	if err != nil || !reflect.DeepEqual(response, terminal) || archived.ReleasePending {
		t.Fatalf("archive changed the original terminal receipt or released dispatch: %+v (%v)", response, err)
	}
	if err := peer.EndTenantWriteFreeze(ctx, freeze); err != nil {
		t.Fatal(err)
	}
	view, err := peer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := view.Apply(ctx, []Mutation{{Key: runnerLatestKey(key.Project, task.ID), Delete: true}}); err != nil {
		t.Fatal(err)
	}
	archive, err = peer.ExportFrozenTenantArchive(ctx, beginRunnerArchiveFixture(t, peer, key.Tenant))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchive(ctx, archive); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("cutover accepted a missing Runner task reference: %v", err)
	}
}

func beginRunnerArchiveFixture(t *testing.T, peer *TenantStore, tenant string) TenantPin {
	t.Helper()
	freeze, err := peer.BeginTenantWriteFreeze(t.Context(), tenant, "runner-archive")
	if err != nil {
		t.Fatal(err)
	}
	return freeze
}

func TestScyllaRunnerUnresolvedLookupLeavesTimeForProjectWrites(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	first, peer := &TenantStore{db: db}, &TenantStore{db: db}
	key, _ := setupRuntimeFixture(t, first)
	task := createLeaseTask(t, first, key)
	binding, _ := createScyllaRunnerPolicyFixture(t, first, key)
	jobs, err := first.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("discover automatic task: %+v, %v", jobs, err)
	}
	ref, err := first.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	if err != nil || ref.RequestID == "" {
		t.Fatalf("reserve automatic task: %+v, %v", ref, err)
	}
	work, err := first.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" {
		t.Fatalf("claim automatic outbox: %+v, %v", work, err)
	}
	unknown := storage.RunnerObservation{Status: "unresolved"}
	if result, err := first.ObserveRunnerDispatch(ctx, ref, work.ClaimID, unknown); err != nil || result.TaskID != task.ID {
		t.Fatalf("observe unknown platform state: %+v, %v", result, err)
	}
	prior, err := first.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.ObserveRunnerDispatch(ctx, ref, work.ClaimID, unknown); err != nil {
		t.Fatal(err)
	}
	if current, err := peer.Read(ctx, key.Tenant); err != nil || current.head.revision != prior.head.revision {
		t.Fatalf("unchanged lookup advanced the tenant head: %v", err)
	}
	if err := first.ReleaseRunnerDispatch(ctx, ref, work.ClaimID); err != nil {
		t.Fatal(err)
	}
	if due, err := peer.PendingRunnerDispatches(ctx, key.Tenant, binding.BaseURL); err != nil || len(due) != 0 {
		t.Fatalf("another Hub could immediately repeat the unresolved query: %+v, %v", due, err)
	}
	after, err := first.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	db.memoryTenantBackend.leaseNow = after.head.committedAt.Add(2 * unresolvedRunnerProbeDelay)
	if due, err := peer.PendingRunnerDispatches(ctx, key.Tenant, binding.BaseURL); err != nil || len(due) != 1 || due[0] != ref {
		t.Fatalf("unresolved lookup was not retried when due: %+v, %v", due, err)
	}
	work, err = peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" {
		t.Fatalf("claim due automatic outbox: %+v, %v", work, err)
	}
	if err := peer.ReleaseRunnerDispatch(ctx, ref, work.ClaimID); err != nil {
		t.Fatal(err)
	}
	if _, err := first.BeginRunnerControl(ctx, ref, testOwnerBearer, binding.BaseURL, true); err != nil {
		t.Fatal(err)
	}
	if stop, err := first.ClaimRunnerDispatch(ctx, binding.BaseURL, ref); err != nil || stop.ClaimID == "" || !stop.Dispatch.CancelRequested {
		t.Fatalf("retry delay blocked explicit cancellation: %+v, %v", stop, err)
	}
}
