// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaTaskNotePublishesRenewalAndReplaysAcrossLeaseChanges(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	db.leaseNow = time.Now().UTC().Truncate(time.Millisecond)
	task := createLeaseTask(t, store, project)
	lease, err := store.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("claim: %+v, %v", lease, err)
	}
	in := storage.RuntimeTaskNoteInput{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer},
		ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		Kind: "progress", Body: "Verified fixtures", RequestID: "note-once", InputSHA256: strings.Repeat("a", 64)}
	db.leaseNow = db.leaseNow.Add(time.Minute)
	stale := in
	stale.ClaimToken = "wrong-token"
	_, err = peer.AddRuntimeTaskNote(ctx, stale)
	assertRuntimeFault(t, err, "LEASE_LOST")
	db.failBeforeCAS = true
	_, err = store.AddRuntimeTaskNote(ctx, in)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	db.loseCASReply = true
	first, err := store.AddRuntimeTaskNote(ctx, in)
	if err != nil || len(first.Notes) != 1 || first.Notes[0].Body != in.Body ||
		first.LeaseUntil == nil || !first.LeaseUntil.Equal(db.leaseNow.Add(storage.DefaultTaskLease)) {
		t.Fatalf("note and renewal did not commit together: %+v, %v", first, err)
	}
	db.leaseNow = first.LeaseUntil.Add(leaseClockMargin)
	if count, err := peer.Reap(ctx, project, 1); err != nil || count != 1 {
		t.Fatalf("reap: %d, %v", count, err)
	}
	replay, err := peer.AddRuntimeTaskNote(ctx, in)
	if err != nil || !reflect.DeepEqual(first, replay) {
		t.Fatalf("historical replay changed the original response: %+v, %v", replay, err)
	}
	in.InputSHA256 = strings.Repeat("b", 64)
	_, err = peer.AddRuntimeTaskNote(ctx, in)
	assertRuntimeFault(t, err, "CONFLICT")
	events, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, 0, true)
	if err != nil || len(events.Items) != 4 || events.Items[2].Kind != "task_note_added" || events.Items[3].Kind != "lease_expired" {
		t.Fatalf("note replay or failed command added another event: %+v, %v", events, err)
	}
}

func TestScyllaTaskReleaseFencesRecoveryAndReplaysAfterReclaim(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	task := createLeaseTask(t, store, project)
	claim := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	lease, err := store.Claim(ctx, claim)
	if err != nil || lease == nil {
		t.Fatalf("claim: %+v, %v", lease, err)
	}
	worker := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	ticket, err := store.PrepareResume(ctx, worker, lease.LeaseGeneration)
	if err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimeTaskRelease{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess:      storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer},
		LeaseGeneration: lease.LeaseGeneration},
		RequestID: "release-once", Reason: "Move work to another agent", InputSHA256: strings.Repeat("c", 64)}
	_, err = store.ReleaseRuntimeTask(ctx, in)
	assertRuntimeFault(t, err, "VALIDATION")
	current, err := store.ReadRuntimeTask(ctx, in.TaskAccess)
	if err != nil {
		t.Fatal(err)
	}
	in.ExpectedVersion = current.Version - 1
	_, err = store.ReleaseRuntimeTask(ctx, in)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	in.ExpectedVersion = current.Version
	db.loseCASReply = true
	released, err := store.ReleaseRuntimeTask(ctx, in)
	if err != nil || released.Version != current.Version+1 || released.Generation != lease.LeaseGeneration ||
		released.Status != "todo" || released.Holder != "" || released.LeaseUntil != nil ||
		len(released.Notes) != 1 || released.Notes[0].Kind != "task_force_released" {
		t.Fatalf("release and audit note did not commit together: %+v, %v", released, err)
	}
	_, err = peer.Resume(ctx, worker, ticket.Token)
	assertRuntimeFault(t, err, "LEASE_LOST")
	next, err := peer.Claim(ctx, claim)
	if err != nil || next == nil || next.LeaseGeneration != lease.LeaseGeneration+1 {
		t.Fatalf("released task could not be reclaimed: %+v, %v", next, err)
	}
	replay, err := peer.ReleaseRuntimeTask(ctx, in)
	if err != nil || !reflect.DeepEqual(released, replay) {
		t.Fatalf("release replay changed the result after re-claim: %+v, %v", replay, err)
	}
	latest, err := peer.ReadRuntimeTask(ctx, in.TaskAccess)
	if err != nil || latest.Status != "doing" || latest.Generation != next.LeaseGeneration || len(latest.Notes) != 1 {
		t.Fatalf("release replay changed the replacement lease: %+v, %v", latest, err)
	}
}
