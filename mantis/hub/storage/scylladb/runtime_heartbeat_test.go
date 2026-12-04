// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaKeyedHeartbeatReplaysOriginalReceipt(t *testing.T) {
	db, writer, project, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	db.leaseNow = time.Now().UTC().Truncate(time.Millisecond)
	task := createLeaseTask(t, writer, project)
	lease, err := writer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("first lease: %v", err)
	}
	in := storage.RuntimeTaskHeartbeat{TaskHeartbeat: storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer},
		ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}, Progress: "Verified build"},
		RequestID: "stable-heartbeat", InputSHA256: strings.Repeat("a", 64)}
	db.leaseNow = db.leaseNow.Add(time.Minute)
	db.loseCASReply = true
	first, err := writer.HeartbeatRuntimeTask(ctx, in)
	if err != nil || first.LeaseUntil == nil || !first.LeaseUntil.Equal(db.leaseNow.Add(storage.DefaultTaskLease)) {
		t.Fatalf("heartbeat did not reconcile the original renewal: %v", err)
	}
	db.leaseNow = db.leaseNow.Add(time.Minute)
	replay, err := peer.HeartbeatRuntimeTask(ctx, in)
	if err != nil || !reflect.DeepEqual(first, replay) {
		t.Fatalf("replay did not return the recorded result: %v", err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 3 || page.Items[2].Kind != "task_note_added" {
		t.Fatalf("replay added another progress event: %+v, %v", page, err)
	}
	changed := in
	changed.InputSHA256 = strings.Repeat("b", 64)
	_, err = peer.HeartbeatRuntimeTask(ctx, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	db.leaseNow = first.LeaseUntil.Add(leaseClockMargin)
	_, err = peer.HeartbeatRuntimeTask(ctx, in)
	assertRuntimeFault(t, err, "LEASE_LOST")
}

func TestScyllaKeyedHeartbeatRejectsInvalidAndStaleReceipts(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	ctx := t.Context()
	db.leaseNow = time.Now().UTC().Truncate(time.Millisecond)
	task := createLeaseTask(t, store, project)
	claim := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	lease, err := store.Claim(ctx, claim)
	if err != nil || lease == nil {
		t.Fatalf("first lease: %+v, %v", lease, err)
	}
	in := storage.RuntimeTaskHeartbeat{TaskHeartbeat: storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer},
		ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}}, RequestID: "heartbeat-once"}
	_, err = store.HeartbeatRuntimeTask(ctx, in)
	assertRuntimeFault(t, err, "VALIDATION")
	in.InputSHA256 = strings.Repeat("a", 64)
	first, err := store.HeartbeatRuntimeTask(ctx, in)
	if err != nil || first.LeaseUntil == nil {
		t.Fatalf("keyed heartbeat: %+v, %v", first, err)
	}
	db.leaseNow = first.LeaseUntil.Add(leaseClockMargin)
	if count, err := store.Reap(ctx, project, 1); err != nil || count != 1 {
		t.Fatalf("reap: %d, %v", count, err)
	}
	newLease, err := store.Claim(ctx, claim)
	if err != nil || newLease == nil || newLease.LeaseGeneration <= lease.LeaseGeneration {
		t.Fatalf("replacement lease: %+v, %v", newLease, err)
	}
	in.ClaimToken, in.LeaseGeneration = newLease.Token, newLease.LeaseGeneration
	_, err = store.HeartbeatRuntimeTask(ctx, in)
	assertRuntimeFault(t, err, "LEASE_LOST")
	root, err := store.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	first.LeaseUntil = nil
	body, err := json.Marshal(heartbeatReceipt{Fingerprint: in.InputSHA256, Result: first})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.Apply(ctx, []Mutation{{Key: heartbeatReceiptKey(in, "agent"), Value: body}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.HeartbeatRuntimeTask(ctx, in); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("malformed receipt was accepted: %v", err)
	}
}
