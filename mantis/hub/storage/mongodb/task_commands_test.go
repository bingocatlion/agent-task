// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"mantis.local/mantis/hub/storage"
)

func TestMongoReleaseClearsLeaseAndReplaysWithoutTouchingSuccessor(t *testing.T) {
	lease, row := leaseFixture()
	row.Recovery = &taskRecovery{Digest: digestCredential("test-recovery"), Agent: row.Value.Holder, Generation: row.Value.Generation,
		Expires: claimTime.Add(time.Minute)}
	row.Value.Checkpoint = &storage.TaskCheckpoint{Version: 1, Snapshot: storage.TaskSnapshot{NextStep: "Continue from here"}}
	in := storage.RuntimeTaskRelease{ActiveTaskLease: lease, ExpectedVersion: row.Value.Version, RequestID: "release-1",
		Reason: "Agent asked to pause", InputSHA256: strings.Repeat("a", 64)}
	ok := mongoWriteAccepted()
	prefix := append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row))
	replies := append(prefix[:7:7], ok, ok, ok, findTasksReply(dependencyCollection), ok, ok)
	store, commands := mockTaskStore(t, replies...)
	out, err := store.ReleaseRuntimeTask(t.Context(), in)
	if err != nil || out.Status != "todo" || out.Holder != "" || out.LeaseUntil != nil || out.Generation != row.Value.Generation ||
		out.Version != row.Value.Version+1 || out.Checkpoint == nil || len(out.Notes) != 1 || out.Notes[0].Body != in.Reason {
		t.Fatalf("unexpected release result: %+v (%v)", out, err)
	}
	set := mongoUpdateFields(t, (*commands)[9].Command)
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[8].Command)
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*commands)[11].Command)
	if set.Lookup("$unset", "recovery").Type == 0 || set.Lookup("$unset", "claim_digest").Type == 0 ||
		event.Value.Kind != "task_released" || event.ID.Cursor != out.Notes[0].ID ||
		receipt.ID.Kind != releaseTaskCommand || bytes.Contains(receipt.Body, []byte(lease.ClaimToken)) ||
		(*commands)[12].CommandName != "commitTransaction" {
		t.Fatal("release did not commit a redacted receipt, event and invalidation together")
	}
	store, commands = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, receipt), ok)...)
	replay, err := store.ReleaseRuntimeTask(t.Context(), in)
	if err != nil || replay.Version != out.Version || replay.Status != "todo" || len(*commands) != 7 ||
		(*commands)[6].CommandName != "commitTransaction" {
		t.Fatalf("release replay touched the successor or lost the original result: %v", err)
	}

	in.LeaseGeneration++
	store, commands = mockTaskStore(t, append(prefix[:7:7], ok)...)
	_, err = store.ReleaseRuntimeTask(t.Context(), in)
	assertClaimFault(t, err, "LEASE_LOST")
	if (*commands)[7].CommandName != "abortTransaction" {
		t.Fatal("stale release reached mutation code")
	}
}

func TestMongoProgressNoteAndRenewalAreAtomic(t *testing.T) {
	lease, row := leaseFixture()
	in := storage.RuntimeTaskNoteInput{ActiveTaskLease: lease, Kind: "progress", Body: "Done with fixtures",
		RequestID: "note-1", InputSHA256: strings.Repeat("b", 64)}
	ok := mongoWriteAccepted()
	prefix := append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row))
	replies := append(prefix[:7:7], ok, ok, ok, ok, findTasksReply(dependencyCollection), ok, ok)
	store, commands := mockTaskStore(t, replies...)
	out, err := store.AddRuntimeTaskNote(t.Context(), in)
	if err != nil || out.LeaseUntil == nil || !out.LeaseUntil.Equal(claimTime.Add(storage.DefaultTaskLease)) ||
		len(out.Notes) != 1 || out.Notes[0].Kind != in.Kind || out.Notes[0].Body != in.Body {
		t.Fatalf("unexpected leased note: %+v (%v)", out, err)
	}
	changed := mongoUpdateFields(t, (*commands)[10].Command).Lookup("$set", "value").Document()
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[9].Command)
	if !changed.Lookup("leaseuntil").Time().Equal(*out.LeaseUntil) || event.Value.Kind != "task_note_added" ||
		event.ID.Cursor != out.Notes[0].ID || (*commands)[13].CommandName != "commitTransaction" {
		t.Fatal("progress did not renew the lease and publish the event atomically")
	}
	ackLost := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	store, recovery := mockTaskStore(t, append(append(replies[:13:13], ackLost, ok), missingWorkerReceiptReplies()...)...)
	unconfirmed, err := store.AddRuntimeTaskNote(t.Context(), in)
	assertReadOnlyWorkerReceiptLookup(t, *recovery, 14)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed.ID != "" {
		t.Fatal("an unknown note commit returned an unconfirmed task")
	}
	expired := claimTime.Add(-time.Second)
	row.Value.LeaseUntil = &expired
	store, commands = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row), ok)...)
	_, err = store.AddRuntimeTaskNote(t.Context(), in)
	assertClaimFault(t, err, "LEASE_LOST")
	if (*commands)[7].CommandName != "abortTransaction" {
		t.Fatal("expired lease could annotate or renew the task")
	}
}

// workerReceiptAuthorityReplies supplies the Worker checks for a fresh read-only recovery snapshot.
func workerReceiptAuthorityReplies() []bson.D {
	authority := runtimeReadReplies("", "both")
	return append(authority[:3:3],
		findTasksReply(projectCollection, projectState{ID: keyForProject(claimProject), UnblockOn: "done", LeaseClock: claimTime}),
		findTasksReply(credentialCollection, bson.M{"expires_at": claimTime.Add(time.Hour)}),
	)
}

// missingWorkerReceiptReplies lets a worker reach the receipt lookup after a rejected commit.
func missingWorkerReceiptReplies() []bson.D {
	return append(workerReceiptAuthorityReplies(), findTasksReply(receiptCollection), mongoWriteAccepted())
}

func assertReadOnlyWorkerReceiptLookup(t *testing.T, commands []event.CommandStartedEvent, start int) {
	t.Helper()
	if len(commands) < start {
		t.Fatalf("expected at least %d commands before the recovery, got %d", start, len(commands))
	}
	var names []string
	for _, command := range commands[start:] {
		names = append(names, command.CommandName)
	}
	expected := []string{"abortTransaction", "find", "find", "find", "find", "find", "find", "abortTransaction"}
	if !slices.Equal(names, expected) {
		t.Fatalf("recovery checked something other than authority and original receipt: %v", names)
	}
}

func taskEditFixture(row taskDocument) storage.RuntimeTaskEdit {
	return storage.RuntimeTaskEdit{TaskAccess: storage.TaskAccess{ProjectKey: claimProject, TaskID: row.ID.Task, Credential: "fixture-owner"},
		RequestID: "edit-1", ExpectedVersion: row.Value.Version, InputSHA256: strings.Repeat("d", 64)}
}

func TestMongoTaskEditChecksVersionAndAllowedStatus(t *testing.T) {
	row := claimFixtureRow("task-a", "todo")
	title, blocked := "Update Go task", "blocked"
	in := storage.RuntimeTaskUpdate{RuntimeTaskEdit: taskEditFixture(row), Title: &title, Status: &blocked}
	ok := mongoWriteAccepted()
	prefix := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row))
	store, commands := mockTaskStore(t, append(prefix[:5:5], ok, ok, ok, findTasksReply(dependencyCollection), ok, ok)...)
	out, err := store.UpdateRuntimeTask(t.Context(), in)
	if err != nil || out.Title != title || out.Status != blocked || out.Version != row.Value.Version+1 ||
		(*commands)[10].CommandName != "commitTransaction" {
		t.Fatalf("versioned metadata edit failed: %+v (%v)", out, err)
	}
	in.ExpectedVersion++
	store, commands = mockTaskStore(t, append(prefix[:5:5], ok)...)
	_, err = store.UpdateRuntimeTask(t.Context(), in)
	assertClaimFault(t, err, "VERSION_CONFLICT")
	if (*commands)[5].CommandName != "abortTransaction" {
		t.Fatal("stale metadata edit reached task mutation")
	}
	done := "done"
	in.Status = &done
	store, commands = mockTaskStore(t)
	_, err = store.UpdateRuntimeTask(t.Context(), in)
	assertClaimFault(t, err, "VALIDATION")
	if len(*commands) != 0 {
		t.Fatal("unsupported manual status reached the database")
	}
}
