// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaClaimPublishesOneGeneration(t *testing.T) {
	_, owner, project, _ := runtimeFixture(t)
	rows, err := owner.CreateRuntimeTasks(t.Context(), taskBatch(project, testOwnerBearer, "create"))
	if err != nil || len(rows) != 1 {
		t.Fatalf("create task: %+v %v", rows, err)
	}
	lease, err := owner.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: rows[0].ID, Credential: testAgentBearer, RequestID: "claim"})
	if err != nil || lease == nil || lease.Attempt != 1 || lease.LeaseGeneration != 1 || lease.Token == "" {
		t.Fatalf("expected first lease generation, got %+v %v", lease, err)
	}
}

const secondWorkerBearer = "fixture-second-worker-credential"

func TestScyllaTwoWorkersCompeteAndReaperFencesOldGeneration(t *testing.T) {
	db, first, project, _ := runtimeFixture(t)
	second := &TenantStore{db: db}
	if _, _, err := first.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer,
		ID: "standby", Name: "Standby", Scope: "write", Credential: secondWorkerBearer}); err != nil {
		t.Fatal(err)
	}
	task := createLeaseTask(t, first, project)
	db.leaseNow = time.Now().UTC().Truncate(time.Millisecond)
	type claimOutcome struct {
		cmd   storage.TaskClaimCommand
		lease *storage.TaskLease
		err   error
	}
	results := make(chan claimOutcome, 2)
	for i, peer := range []*TenantStore{first, second} {
		token := []string{testAgentBearer, secondWorkerBearer}[i]
		go func() {
			cmd := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, RequestID: fmt.Sprintf("parallel-%d", i), Credential: token}
			lease, err := peer.Claim(t.Context(), cmd)
			results <- claimOutcome{cmd: cmd, lease: lease, err: err}
		}()
	}
	var winner claimOutcome
	for range 2 {
		out := <-results
		switch {
		case out.err != nil:
			assertRuntimeFault(t, out.err, "NOT_CLAIMABLE")
		case out.lease != nil && winner.lease == nil:
			winner = out
		default:
			t.Fatalf("unexpected additional successful lease: %+v", out.lease)
		}
	}
	if winner.lease == nil {
		t.Fatal("no worker obtained the task")
	}
	db.leaseNow = db.leaseNow.Add(10 * time.Minute)
	ping := storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: project,
		TaskID: task.ID, Credential: winner.cmd.Credential}, LeaseGeneration: winner.lease.LeaseGeneration, ClaimToken: winner.lease.Token}, Progress: "Compiling"}
	renewed, err := second.Heartbeat(t.Context(), ping)
	if err != nil || renewed.LeaseGeneration != winner.lease.LeaseGeneration || !renewed.LeaseUntil.Equal(db.leaseNow.Add(storage.DefaultTaskLease)) {
		t.Fatalf("heartbeat did not renew the same generation: %+v %v", renewed, err)
	}
	db.leaseNow = renewed.LeaseUntil
	if count, err := first.Reap(t.Context(), project, 1); err != nil || count != 0 {
		t.Fatalf("reap crossed the time uncertainty window: %d %v", count, err)
	}
	if _, err := first.Heartbeat(t.Context(), ping); err == nil {
		t.Fatal("renewed an expired lease inside the uncertainty window")
	}
	db.leaseNow = renewed.LeaseUntil.Add(leaseClockMargin)
	if count, err := first.Reap(t.Context(), project, 1); err != nil || count != 1 {
		t.Fatalf("expected one expiry recovery: %d %v", count, err)
	}
	takeover := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, RequestID: "takeover", Credential: testAgentBearer}
	if winner.cmd.Credential == testAgentBearer {
		takeover.Credential = secondWorkerBearer
	}
	next, err := second.Claim(t.Context(), takeover)
	if err != nil || next.LeaseGeneration != winner.lease.LeaseGeneration+1 || next.Attempt != 2 || next.Token == winner.lease.Token {
		t.Fatalf("takeover did not fence the first lease: %+v %v", next, err)
	}
	_, err = first.Heartbeat(t.Context(), ping)
	assertRuntimeFault(t, err, "LEASE_LOST")
	_, err = first.Claim(t.Context(), winner.cmd)
	assertRuntimeFault(t, err, "LEASE_LOST")
	page, err := second.ReadRuntimeProjectEvents(t.Context(), project, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 5 || page.Items[3].Kind != "lease_expired" || page.Items[4].Kind != "task_claimed" {
		t.Fatalf("unexpected claim, progress and expiry events: %+v %v", page, err)
	}
}

func TestScyllaClaimLostResponseReplaysEncryptedReceipt(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	cmd := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, RequestID: "claim-dropped-ack", Credential: testAgentBearer}
	db.loseCASReply = true
	lease, err := store.Claim(t.Context(), cmd)
	if err != nil || lease == nil {
		t.Fatalf("could not recover published lease: %+v %v", lease, err)
	}
	peer := &TenantStore{db: db}
	replayed, err := peer.Claim(t.Context(), cmd)
	if err != nil || !reflect.DeepEqual(lease, replayed) {
		t.Fatalf("the original result did not replay: %+v %v", replayed, err)
	}
	for _, body := range db.nodes {
		var node treeNode
		if err := json.Unmarshal(body, &node); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(node.Value, []byte(lease.Token)) {
			t.Fatal("claim credential was stored in plaintext")
		}
	}
	cmd.Labels = []string{"changed"}
	_, err = peer.Claim(t.Context(), cmd)
	assertRuntimeFault(t, err, "CONFLICT")
	more, err := store.CreateRuntimeTasks(t.Context(), taskBatch(project, testOwnerBearer, "another-task"))
	if err != nil || len(more) != 1 {
		t.Fatalf("create recovery fixture: %+v %v", more, err)
	}
	db.failBeforeCAS = true
	retry := storage.TaskClaimCommand{ProjectKey: project, TaskID: more[0].ID, RequestID: "claim-before-commit", Credential: testAgentBearer}
	result, err := peer.Claim(t.Context(), retry)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if result != nil {
		t.Fatal("returned a lease that the authority did not publish")
	}
	result, err = store.Claim(t.Context(), retry)
	if err != nil || result == nil || result.LeaseGeneration != 1 {
		t.Fatalf("the same request did not recover cleanly: %+v %v", result, err)
	}
}

func TestScyllaFifthLeaseExpiryBlocksAnotherAttempt(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	db.leaseNow = time.Now().UTC().Truncate(time.Millisecond)
	for attempt := 1; attempt <= storage.MaxTaskAttempts; attempt++ {
		cmd := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
		lease, err := store.Claim(t.Context(), cmd)
		if err != nil || lease.Attempt != int64(attempt) {
			t.Fatalf("attempt %d: %+v %v", attempt, lease, err)
		}
		db.leaseNow = lease.LeaseUntil.Add(leaseClockMargin)
		if count, err := store.Reap(t.Context(), project, 1); err != nil || count != 1 {
			t.Fatalf("reap attempt %d: %d %v", attempt, count, err)
		}
	}
	got, err := store.ReadRuntimeTask(t.Context(), storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer})
	if err != nil || got.Status != "blocked" || got.Holder != "" || got.LeaseUntil != nil || len(got.Notes) != storage.MaxTaskAttempts {
		t.Fatalf("unbounded expired retries: %+v %v", got, err)
	}
	_, err = store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	assertRuntimeFault(t, err, "NOT_CLAIMABLE")
}

func TestScyllaLeaseClockRejectsDriftAndExpiryDuringStaging(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	at := time.Now().UTC().Truncate(time.Millisecond)
	if err := checkClockSample(at, at.Add(50*time.Millisecond), at); err != nil {
		t.Fatal(err)
	}
	assertRuntimeFault(t, checkClockSample(at, at.Add(50*time.Millisecond), at.Add(3*time.Second)), "CLOCK_UNSAFE")
	assertRuntimeFault(t, checkClockSample(at, at.Add(3*time.Second), at.Add(time.Second)), "CLOCK_UNSAFE")
	db.leaseSamples = []time.Time{at, at.Add(storage.DefaultTaskLease)}
	db.beforeCAS = func() { t.Fatal("clock fence allowed publication after the new lease expired") }
	_, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	assertRuntimeFault(t, err, "LEASE_LOST")
	row, err := store.ReadRuntimeTask(t.Context(), storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer})
	if err != nil || row.Status != "todo" || len(db.leaseSamples) != 0 {
		t.Fatalf("stale clock advanced task state: %+v %v", row, err)
	}
}

func TestScyllaQueueRespectsDependencyAndStableEmptyResult(t *testing.T) {
	_, store, project, _ := runtimeFixture(t)
	in := taskBatch(project, testOwnerBearer, "create")
	in.Drafts = []storage.RuntimeTaskDraft{{Ref: "first", Title: "first", Labels: []string{"worker"}},
		{Ref: "blocked", Title: "blocked", Priority: 99, DependsRefs: []string{"first"}, Labels: []string{"worker"}},
		{Ref: "manual", Title: "manual", Priority: 199, HumanOnly: true, Labels: []string{"worker"}}}
	rows, err := store.CreateRuntimeTasks(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	cmd := storage.TaskClaimCommand{ProjectKey: project, Credential: testAgentBearer, Labels: []string{"worker"}, RequestID: "claim-eligible"}
	got, err := store.Claim(t.Context(), cmd)
	if err != nil || got == nil || got.TaskID != rows[0].ID {
		t.Fatalf("claim did not respect dependency and manual task constraints: %+v %v", got, err)
	}
	cmd.RequestID = "no-eligible"
	if lease, err := store.Claim(t.Context(), cmd); err != nil || lease != nil {
		t.Fatalf("expected no eligible task: %+v %v", lease, err)
	}
	extra := taskBatch(project, testOwnerBearer, "fresh-task")
	extra.Drafts[0].Labels = cmd.Labels
	if _, err := store.CreateRuntimeTasks(t.Context(), extra); err != nil {
		t.Fatal(err)
	}
	if lease, err := store.Claim(t.Context(), cmd); err != nil || lease != nil {
		t.Fatalf("empty receipt was not stable: %+v %v", lease, err)
	}
}

func createLeaseTask(t *testing.T, store *TenantStore, project storage.ProjectKey) storage.RuntimeTask {
	t.Helper()
	rows, err := store.CreateRuntimeTasks(t.Context(), taskBatch(project, testOwnerBearer, "lease-task"))
	if err != nil || len(rows) != 1 {
		t.Fatalf("create task: %+v %v", rows, err)
	}
	return rows[0]
}
