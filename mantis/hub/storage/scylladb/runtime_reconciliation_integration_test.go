//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

type lostAdmissionReplyBackend struct {
	*cqlCatalog
	interrupted      bool
	dropConfirmation bool
}

func (db *lostAdmissionReplyBackend) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	applied, err := db.cqlCatalog.compareProtection(ctx, tenant, before, after)
	if applied && err == nil && !db.interrupted {
		db.interrupted, db.dropConfirmation = true, true
		return false, context.DeadlineExceeded
	}
	return applied, err
}

func (db *lostAdmissionReplyBackend) readProtection(ctx context.Context, tenant string) (tenantProtectionState, error) {
	if db.dropConfirmation {
		db.dropConfirmation = false
		return tenantProtectionState{}, context.DeadlineExceeded
	}
	return db.cqlCatalog.readProtection(ctx, tenant)
}

func TestLiveScyllaTenantReusesAdmissionAfterLostCQLReplyAndConfirmation(t *testing.T) {
	// given
	catalog, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	prior, err := peer.tenantProtection(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	faults := &lostAdmissionReplyBackend{cqlCatalog: catalog.cqlCatalog}
	writer.db = faults
	input := taskBatch(project, testAgentBearer, "lost-admission-reply")

	// when
	rows, err := writer.CreateRuntimeTasks(ctx, input)

	// then
	if err != nil || !faults.interrupted || faults.dropConfirmation || len(rows) != 1 {
		t.Fatalf("the native write did not recover protection admission: %v", err)
	}
	state, err := peer.tenantProtection(ctx, project.Tenant)
	if err != nil || state.Revision != prior.Revision+3 || len(state.Pins) != 0 || len(state.Publications) != 0 {
		t.Fatalf("expected a single native admission, witness and release: %+v, %v", state, err)
	}
	if replayed, err := peer.CreateRuntimeTasks(ctx, input); err != nil || !reflect.DeepEqual(replayed, rows) {
		t.Fatalf("the other session did not recover the original task: %v", err)
	}
	if cursor := liveProjectCursor(t, peer, project); cursor != 1 {
		t.Fatalf("expected exactly one event after replay, got cursor %d", cursor)
	}
}

func TestLiveScyllaTenantReconcilesAutomaticRunnerReservationAfterLostCQLReply(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	binding, _ := createScyllaRunnerPolicyFixture(t, writer, project)
	task := createLeaseTask(t, writer, project)
	ctx := t.Context()
	jobs, err := writer.AutomaticRunnerWork(ctx, project.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("discover automatic work: %+v, %v", jobs, err)
	}
	cursor := liveProjectCursor(t, peer, project)
	interrupted := false
	faults.interruptResult = func() error {
		interrupted = true
		if _, err := peer.PutRunnerAutoPolicy(ctx, project, testOwnerBearer, storage.AutoDispatchPolicy{}); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	ref, err := writer.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	if err != nil || !interrupted || !validRunnerRef(ref) {
		t.Fatalf("could not reconcile automatic Runner reservation in the newer root: %+v, %v", ref, err)
	}
	listed, err := peer.PendingRunnerDispatches(ctx, project.Tenant, binding.BaseURL)
	if err != nil || !reflect.DeepEqual(listed, []storage.RunnerDispatchRef{ref}) {
		t.Fatalf("peer did not recover the sole pending dispatch: %+v, %v", listed, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil {
		t.Fatal(err)
	}
	reservations := 0
	for _, event := range page.Items {
		if event.Kind == "dispatch_reserved" && event.TaskID == task.ID {
			reservations++
		}
	}
	if reservations != 1 {
		t.Fatalf("expected one reservation event for the task, got %d", reservations)
	}
	work, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" || !work.Dispatch.Automatic {
		t.Fatalf("peer could not claim the original outbox entry: %+v, %v", work, err)
	}
	if allowed, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID); err != nil || allowed {
		t.Fatalf("recovery bypassed the disabled policy: allowed=%v, error=%v", allowed, err)
	}
}

func TestLiveScyllaTenantReconcilesTerminalRunnerResultAfterLostCQLReply(t *testing.T) {
	// given
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	binding, _ := createScyllaRunnerPolicyFixture(t, writer, project)
	task := createLeaseTask(t, writer, project)
	ctx := t.Context()
	jobs, err := writer.AutomaticRunnerWork(ctx, project.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("discover automatic Runner work: %+v, %v", jobs, err)
	}
	ref, err := writer.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	if err != nil {
		t.Fatal(err)
	}
	work, err := writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" || !work.CanAdvance {
		t.Fatalf("claim the original Runner work: %v", err)
	}
	observation := storage.RunnerObservation{RunID: "verified-run", Status: "succeeded", Evidence: "Runner produced the requested artifact"}
	cursor := liveProjectCursor(t, peer, project)

	// when
	faults.failBefore = context.DeadlineExceeded
	uncertain, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observation)
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" || uncertain.Terminal() {
		t.Errorf("expected COMMIT_UNKNOWN before the original result was published, got %v", err)
	}
	if liveProjectCursor(t, peer, project) != cursor {
		t.Fatal("the unpublished result advanced the project cursor")
	}
	interrupted := false
	faults.interruptResult = func() error {
		interrupted = true
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "after-runner-result")); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	result, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observation)

	// then
	if err != nil || !interrupted || result.TaskID != task.ID || result.RunID != observation.RunID || result.Status != "succeeded" {
		t.Fatalf("could not reconcile the terminal Runner result in the newer root: %v", err)
	}
	if replayed, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observation); err != nil || !reflect.DeepEqual(replayed, result) {
		t.Fatalf("peer did not recover the same result: %v", err)
	}
	changed := observation
	changed.Evidence = "different artifact"
	_, err = peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	current, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer})
	if err != nil || current.Status != "review" || current.Revision != 1 || len(current.Notes) != 1 || current.Notes[0].Body != observation.Evidence {
		t.Fatalf("the original task did not receive one review submission and its evidence: %+v, %v", current, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil || len(page.Items) != 1 || page.Items[0].TaskID != task.ID || page.Items[0].Kind != "task_handoff" {
		t.Fatalf("the terminal result did not publish exactly one task event: %+v, %v", page, err)
	}
	if pending, err := peer.PendingRunnerDispatches(ctx, project.Tenant, binding.BaseURL); err != nil || len(pending) != 0 {
		t.Fatalf("terminal publication left its outbox entry pending: %+v, %v", pending, err)
	}
}

func TestLiveScyllaTenantReconcilesClaimAfterLostCQLReply(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	task := createLeaseTask(t, writer, project)
	ctx := t.Context()
	before := liveProjectCursor(t, peer, project)
	cmd := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer, RequestID: "reply-lost"}
	interrupted := false
	faults.interruptResult = func() error {
		interrupted = true
		// Advance the tenant beyond the accepted CAS. The writer must find the stored receipt in the newer root.
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "after-publish")); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	lease, err := writer.Claim(ctx, cmd)
	if err != nil || !interrupted || lease == nil || lease.LeaseGeneration != 1 || lease.Token == "" {
		t.Fatalf("unknown CQL result did not reconcile a first-generation lease: %v", err)
	}
	replay, err := peer.Claim(ctx, cmd)
	if err != nil || !reflect.DeepEqual(lease, replay) {
		t.Fatalf("peer did not recover the same lease: %v", err)
	}
	if after := liveProjectCursor(t, peer, project); after != before+1 {
		t.Fatalf("claim or replay emitted duplicate events: %d -> %d", before, after)
	}
	changed := cmd
	changed.Labels = []string{"different"}
	_, err = peer.Claim(ctx, changed)
	assertRuntimeFault(t, err, "CONFLICT")

	rows, err := writer.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "before-cas-task"))
	if err != nil || len(rows) != 1 {
		t.Fatalf("create timeout test task: %v", err)
	}
	before = liveProjectCursor(t, peer, project)
	cmd.TaskID, cmd.RequestID = rows[0].ID, "not-confirmed"
	faults.failBefore = context.DeadlineExceeded
	lease, err = writer.Claim(ctx, cmd)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if lease != nil || liveProjectCursor(t, peer, project) != before {
		t.Fatal("an unconfirmed result published a lease or an event")
	}
	lease, err = peer.Claim(ctx, cmd)
	if err != nil || lease == nil || lease.LeaseGeneration != 1 || liveProjectCursor(t, peer, project) != before+1 {
		t.Fatalf("retry did not publish exactly one first-generation lease: %v", err)
	}
}

func TestLiveScyllaTenantReplaysKeyedHeartbeatAfterLostCQLReply(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	task := createLeaseTask(t, writer, project)
	ctx := t.Context()
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	lease, err := writer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("claim before heartbeat: %v", err)
	}
	in := storage.RuntimeTaskHeartbeat{TaskHeartbeat: storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: access, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}, Progress: "Verified"},
		RequestID: "heartbeat-timeout", InputSHA256: strings.Repeat("b", 64)}
	before := liveProjectCursor(t, peer, project)
	interrupted := false
	faults.interruptResult = func() error {
		interrupted = true
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "after-heartbeat")); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	original, err := writer.HeartbeatRuntimeTask(ctx, in)
	if err != nil || !interrupted || original.LeaseUntil == nil || original.Generation != lease.LeaseGeneration ||
		!original.LeaseUntil.After(lease.LeaseUntil) {
		t.Fatalf("committed heartbeat did not reconcile the original renewal: %v", err)
	}
	head, err := peer.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := peer.HeartbeatRuntimeTask(ctx, in)
	if err != nil || !reflect.DeepEqual(replay, original) {
		t.Fatalf("heartbeat replay differed from the original response: %v", err)
	}
	af, err := writer.Read(ctx, project.Tenant)
	if err != nil || !sameTenantHeadPosition(af.head, head.head) || liveProjectCursor(t, peer, project) != before+1 {
		t.Fatalf("heartbeat replay changed the task head or duplicated progress: %v", err)
	}
	in.InputSHA256 = strings.Repeat("c", 64)
	_, err = writer.HeartbeatRuntimeTask(ctx, in)
	assertRuntimeFault(t, err, "CONFLICT")

	in.RequestID = "unconfirmed-heartbeat"
	faults.failBefore = context.DeadlineExceeded
	unknown, err := writer.HeartbeatRuntimeTask(ctx, in)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if unknown.ID != "" {
		t.Fatal("an unconfirmed heartbeat returned task state")
	}
	retried, err := peer.HeartbeatRuntimeTask(ctx, in)
	if err != nil || retried.ID != task.ID || retried.LeaseUntil == nil || retried.LeaseUntil.Before(*original.LeaseUntil) {
		t.Fatalf("uncommitted heartbeat could not be retried: %v", err)
	}
}

func TestLiveScyllaTenantRecoversExpiredLeaseAndFencesOldGeneration(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer,
		ID: "standby", Name: "Standby", Scope: "write", Credential: secondWorkerBearer}); err != nil {
		t.Fatal(err)
	}
	task := createLeaseTask(t, writer, project)
	cmd := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer, RequestID: "first-generation"}
	claimStarted, err := writer.db.leaseTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := writer.Claim(ctx, cmd)
	if err != nil || lease == nil || lease.LeaseGeneration != 1 {
		t.Fatalf("first worker did not acquire the lease: %v", err)
	}
	claimFinished, err := writer.db.leaseTime(ctx)
	if err != nil || lease.LeaseUntil.Before(claimStarted.Add(storage.DefaultTaskLease)) || lease.LeaseUntil.After(claimFinished.Add(storage.DefaultTaskLease)) {
		t.Fatalf("lease deadline did not use the default duration and database clock: %v", err)
	}
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	ping := storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: access, ClaimToken: lease.Token,
		LeaseGeneration: lease.LeaseGeneration}, Progress: "Working"}
	renewed, err := peer.Heartbeat(ctx, ping)
	if err != nil || renewed == nil || renewed.LeaseGeneration != lease.LeaseGeneration || renewed.LeaseUntil.Before(lease.LeaseUntil) {
		t.Fatalf("heartbeat did not renew the first generation: %v", err)
	}
	waitForFixtureReplicaStop(t)
	// Shorten only this fixture's persisted deadline. Reaping and clock checks use real database time.
	now, err := peer.db.leaseTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deadline := now.Add(2 * time.Second)
	_, err = runRuntimeMutation(ctx, peer, project.Tenant, func(tx *runtimeMutation) (bool, error) {
		row, err := loadTaskRecord(ctx, tx.snapshot, project.Project, task.ID)
		if err != nil {
			return false, err
		}
		row.LeaseUntil = &deadline
		return true, tx.putLeasedTask(row)
	})
	if err != nil {
		t.Fatal(err)
	}
	if count, err := peer.Reap(ctx, project, 1); err != nil || count != 0 {
		t.Fatalf("reaper ignored the lease uncertainty window: %d, %v", count, err)
	}
	waitForDatabaseClock(t, peer, deadline.Add(leaseClockMargin))
	before := liveProjectCursor(t, peer, project)
	if count, err := peer.Reap(ctx, project, 1); err != nil || count != 1 {
		t.Fatalf("exactly one expired lease should be recovered: %d, %v", count, err)
	}
	takeover := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: secondWorkerBearer, RequestID: "takeover"}
	next, err := peer.Claim(ctx, takeover)
	if err != nil || next == nil || next.LeaseGeneration != lease.LeaseGeneration+1 || next.Attempt != 2 || next.Token == lease.Token {
		t.Fatalf("second worker did not take over with a new generation: %v", err)
	}
	_, err = writer.Heartbeat(ctx, ping)
	assertRuntimeFault(t, err, "LEASE_LOST")
	_, err = writer.Claim(ctx, cmd)
	assertRuntimeFault(t, err, "LEASE_LOST")
	page, err := writer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, before, true)
	if err != nil || len(page.Items) != 2 || page.Items[0].Kind != "lease_expired" || page.Items[1].Kind != "task_claimed" {
		t.Fatalf("authority did not publish one recovery and one takeover: %+v, %v", page, err)
	}
	t.Log("The original generation was fenced and the only new events were lease expiry and takeover")
}

func TestLiveScyllaTenantRejectsClockBehindCommittedHead(t *testing.T) {
	backend, writer, peer := liveRuntimeStores(t)
	wrongDC := backend.config
	wrongDC.DataCenter = "nonexistent_dc"
	misconfigured, wrongDCErr := OpenTenants(t.Context(), wrongDC)
	if wrongDCErr == nil {
		misconfigured.Close()
		t.Fatal("a session in the wrong write data center was accepted")
	}
	if !strings.Contains(wrongDCErr.Error(), "data center") {
		t.Fatalf("unexpected wrong data center diagnostic: %v", wrongDCErr)
	}
	project, _ := setupRuntimeFixture(t, writer)
	task := createLeaseTask(t, writer, project)
	ctx := t.Context()
	before := liveProjectCursor(t, peer, project)
	prior, err := peer.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	actual, err := peer.db.leaseTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	future := prior.head
	future.revision++
	// Emulate a previous coordinator whose clock was ahead, using only this test tenant's head.
	future.committedAt = actual.Add(time.Minute)
	if applied, err := backend.cqlCatalog.compareHead(ctx, project.Tenant, prior.head, future); err != nil || !applied {
		t.Fatalf("install future watermark: %v, %v", applied, err)
	}
	cmd := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer, RequestID: "clock-behind"}
	lease, err := writer.Claim(ctx, cmd)
	assertRuntimeFault(t, err, "CLOCK_UNSAFE")
	if lease != nil || liveProjectCursor(t, peer, project) != before {
		t.Fatal("an unsafe clock published a task lease or an event")
	}
}

func liveProjectCursor(t *testing.T, peer *TenantStore, project storage.ProjectKey) int64 {
	t.Helper()
	page, err := peer.ReadRuntimeProjectEvents(t.Context(), project, testOwnerBearer, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	return page.Next
}

func waitForDatabaseClock(t *testing.T, peer *TenantStore, deadline time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for {
		now, err := peer.db.leaseTime(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !now.Before(deadline) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("database clock did not pass the test lease deadline")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitForFixtureReplicaStop(t *testing.T) {
	t.Helper()
	dir := os.Getenv("MANTIS_SCYLLADB_TEST_REPLICA_GATE")
	if dir == "" {
		return
	}
	// Restore the replica before the keyspace cleanup, which requires schema agreement.
	t.Cleanup(func() {
		if err := os.WriteFile(filepath.Join(dir, "checks-complete"), nil, 0600); err != nil {
			t.Error(err)
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		if err := waitForFixtureFile(ctx, filepath.Join(dir, "replica-rejoined")); err != nil {
			t.Errorf("replica did not rejoin before schema cleanup: %v", err)
		}
	})
	if err := os.WriteFile(filepath.Join(dir, "ready"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := waitForFixtureFile(ctx, filepath.Join(dir, "replica-stopped")); err != nil {
		t.Fatalf("replica stop was not confirmed: %v", err)
	}
}

func waitForFixtureFile(ctx context.Context, path string) error {
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
