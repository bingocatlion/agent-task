// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// leaseFixture provides a usable task lease as seen in a native MongoDB snapshot.
func leaseFixture() (storage.ActiveTaskLease, taskDocument) {
	lease := storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: claimProject, TaskID: "task-a", Credential: "fixture-worker"},
		LeaseGeneration: 2, ClaimToken: "fixture-claim-secret"}
	row := claimFixtureRow(lease.TaskID, "doing")
	until := claimTime.Add(time.Minute)
	row.Value.Holder, row.Value.Generation, row.Value.Attempt, row.Value.LeaseUntil = "agent", lease.LeaseGeneration, 1, &until
	row.ClaimDigest = digestCredential(lease.ClaimToken)
	return lease, row
}

// mongoWriteAccepted builds an acknowledged write reply used by transaction tests.
func mongoWriteAccepted() bson.D {
	return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
}

// TestMongoHeartbeatCommitsProgressAndReplaysWithoutRenewing checks the exact same-key response and atomic writes.
func TestMongoHeartbeatCommitsProgressAndReplaysWithoutRenewing(t *testing.T) {
	lease, row := leaseFixture()
	input := storage.RuntimeTaskHeartbeat{TaskHeartbeat: storage.TaskHeartbeat{ActiveTaskLease: lease, Progress: "  Verified build  ",
		Machine: "desk", Model: "fixture"}, RequestID: "heartbeat-1", InputSHA256: strings.Repeat("a", 64)}
	ok := mongoWriteAccepted()
	mock := append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row),
		ok, ok, ok, ok, ok, ok)
	store, commands := mockTaskStore(t, mock...)
	out, err := store.HeartbeatRuntimeTask(t.Context(), input)
	if err != nil || out.LeaseUntil == nil || !out.LeaseUntil.Equal(claimTime.Add(storage.DefaultTaskLease)) ||
		out.Version != row.Value.Version || out.Generation != lease.LeaseGeneration || len(out.Notes) != 1 ||
		out.Notes[0].ID != 8 || out.Notes[0].Body != "Verified build" {
		t.Fatalf("unexpected heartbeat result: %v", err)
	}
	expectedWrites := []string{projectCollection, eventCollection, agentCollection, taskCollection, receiptCollection}
	for i, name := range expectedWrites {
		command := (*commands)[7+i]
		if command.Command.Lookup(command.CommandName).StringValue() != name ||
			command.Command.Lookup("txnNumber").AsInt64() != (*commands)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("expected a transactional write to %s", name)
		}
	}
	if bytes.Contains((*commands)[11].Command, []byte(lease.ClaimToken)) || bytes.Contains((*commands)[11].Command, []byte(lease.Credential)) {
		t.Fatal("receipt persisted a credential")
	}
	docs, err := (*commands)[11].Command.Lookup("documents").Array().Values()
	if err != nil || len(docs) != 1 {
		t.Fatal("expected one heartbeat receipt")
	}
	var prior taskResultReceipt
	if err := bson.Unmarshal(docs[0].Document(), &prior); err != nil {
		t.Fatal(err)
	}
	peer, replay := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, prior), ok)...)
	again, err := peer.HeartbeatRuntimeTask(t.Context(), input)
	if err != nil || again.LeaseUntil == nil || *again.LeaseUntil != *out.LeaseUntil || len(again.Notes) != 1 ||
		len(*replay) != 7 || (*replay)[6].CommandName != "commitTransaction" {
		t.Fatalf("heartbeat replay changed the deadline or published another note: %v", err)
	}
	peer, _ = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, prior), ok)...)
	input.InputSHA256 = strings.Repeat("b", 64)
	_, err = peer.HeartbeatRuntimeTask(t.Context(), input)
	assertClaimFault(t, err, "CONFLICT")
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected lost commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	peer, recovery := mockTaskStore(t, append(append(mock[:len(mock)-1:len(mock)-1], unknown, ok), missingWorkerReceiptReplies()...)...)
	unconfirmed, err := peer.HeartbeatRuntimeTask(t.Context(), input)
	assertReadOnlyWorkerReceiptLookup(t, *recovery, len(mock))
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed.ID != "" {
		t.Fatal("returned an unconfirmed result")
	}
	rejected := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 121}, {Key: "errmsg", Value: "injected receipt constraint failure"}}
	peer, rejectedWrites := mockTaskStore(t, append(mock[:11:11], rejected, ok)...)
	unconfirmed, err = peer.HeartbeatRuntimeTask(t.Context(), input)
	if err == nil || unconfirmed.ID != "" || (*rejectedWrites)[12].CommandName != "abortTransaction" {
		t.Fatal("a receipt write failure did not abort the heartbeat transaction")
	}

	fenced := claimFenceReplies()[:2]
	fenced[1] = bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: nil}}
	peer, revoked := mockTaskStore(t, append(fenced, ok)...)
	_, err = peer.HeartbeatRuntimeTask(t.Context(), input)
	assertClaimFault(t, err, "UNAUTHORIZED")
	if (*revoked)[2].CommandName != "abortTransaction" {
		t.Fatal("a revoked identity reached the heartbeat receipt")
	}
}

// TestMongoHeartbeatRejectsOldLeaseAndPreservesProgressThrottle checks the plain worker path.
func TestMongoHeartbeatRejectsOldLeaseAndPreservesProgressThrottle(t *testing.T) {
	lease, row := leaseFixture()
	input := storage.TaskHeartbeat{ActiveTaskLease: lease, Progress: "Duplicate progress"}
	ok := mongoWriteAccepted()
	newer := row
	newer.Value.Generation++
	store, commands := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, newer), ok)...)
	_, err := store.Heartbeat(t.Context(), input)
	assertClaimFault(t, err, "LEASE_LOST")
	if (*commands)[6].CommandName != "abortTransaction" {
		t.Fatal("an obsolete generation reached the heartbeat writes")
	}
	row.Value.Notes = []storage.RuntimeNote{{ID: 7, Author: "agent", Kind: "progress", Created: claimTime.Add(-time.Minute)}}
	later := claimTime.Add(storage.DefaultTaskLease + time.Minute)
	row.Value.LeaseUntil = &later
	store, commands = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, row), ok, ok, ok)...)
	result, err := store.Heartbeat(t.Context(), input)
	if err != nil || result == nil || !result.LeaseUntil.Equal(later) || len(*commands) != 9 ||
		(*commands)[6].Command.Lookup("update").StringValue() != agentCollection ||
		(*commands)[7].Command.Lookup("update").StringValue() != taskCollection {
		t.Fatalf("heartbeat shortened the lease or repeated progress: %v", err)
	}
}

func TestMongoQuietHeartbeatDoesNotWriteTheProjectOrItsAdmissionLane(t *testing.T) {
	lease, row := leaseFixture()
	project := projectState{ID: keyForProject(lease.ProjectKey), LeaseClock: claimTime}
	fences := claimFenceReplies()
	fences[3] = append(findTasksReply(projectCollection, project), bson.E{Key: "value", Value: project})
	fences[0] = bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{
		"actor": "agent", "project": "demo", "channel": "both", "expires_at": claimTime.Add(time.Hour),
	}}}
	ok := mongoWriteAccepted()
	replies := append([]bson.D{ok}, fences[:4]...)
	store, commands := mockTaskStore(t, append(replies, findTasksReply(taskCollection, row), ok, ok, ok)...)
	store.writeAdmission = true
	out, err := store.Heartbeat(t.Context(), storage.TaskHeartbeat{ActiveTaskLease: lease})
	if err != nil || out == nil || !out.LeaseUntil.Equal(claimTime.Add(storage.DefaultTaskLease)) {
		t.Fatalf("ordinary heartbeat failed to renew: %+v %v", out, err)
	}

	admission := (*commands)[0].Command
	lane := admission.Lookup("updates").Array().Index(0).Document().Lookup("q", "_id", "lane").AsInt64()
	if lane == 0 || lane == int64(tenantWriteLane(project.ID).Lane) {
		t.Fatalf("quiet heartbeat used the tenant-wide or project mutation lane: %d", lane)
	}
	if (*commands)[4].CommandName != "find" || (*commands)[4].Command.Lookup("find").StringValue() != projectCollection {
		t.Fatal("quiet heartbeat wrote the project instead of reading the primary lease clock")
	}
	if (*commands)[8].CommandName != "commitTransaction" ||
		(*commands)[8].Command.Lookup("txnNumber").AsInt64() != admission.Lookup("txnNumber").AsInt64() {
		t.Fatal("lease renewal and its admission write did not commit together")
	}
}

func TestMongoWorkerReusesFencedExpiryAtTheProjectClock(t *testing.T) {
	for _, tc := range []struct {
		name    string
		expires time.Time
		denied  bool
	}{
		{name: "valid with a sub-millisecond remainder", expires: claimTime.Add(time.Millisecond)},
		{name: "expired while acquiring project authority", expires: claimTime, denied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fences := claimFenceReplies()
			fences[0] = bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{
				"actor": "agent", "project": "demo", "channel": "both", "expires_at": tc.expires,
				expiryBeforeMillisField: int(100 * time.Microsecond),
			}}}
			store, commands := mockTaskStore(t, append(fences[:4:4], mongoWriteAccepted())...)
			expiry, err := runTransaction(t.Context(), store.db.Client(), "", func(ctx context.Context) (time.Time, error) {
				_, _, expiry, err := store.fenceWorkerProject(ctx, claimProject, "fixture-worker")
				return expiry, err
			})
			if tc.denied {
				assertClaimFault(t, err, "UNAUTHORIZED")
			} else if err != nil || !expiry.Equal(tc.expires.Add(-100*time.Microsecond)) {
				t.Fatalf("did not return the exact fenced credential expiry: %v (%v)", expiry, err)
			}
			if len(*commands) != 5 {
				t.Fatalf("expiry validation reread the credential inside the transaction: %d commands", len(*commands))
			}
		})
	}
}
