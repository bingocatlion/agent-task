// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
)

func verifyMongoExpiryBatchReadback(t *testing.T, writer, peer *Store) {
	t.Run("the second event collision rolls back the whole lease batch", func(t *testing.T) {
		ctx := t.Context()
		key, rows := mongoDueLeases(t, writer, "reap-event-collision")
		before := mongoPlanControlCursor(t, peer, key)
		conflict := eventID{Scope: keyForProject(key), Cursor: before + 2}
		events := writer.db.Collection(eventCollection)
		if _, err := events.InsertOne(ctx, eventDocument{ID: conflict,
			Value: storage.RuntimeProjectEvent{Cursor: conflict.Cursor, Kind: "fixture_collision"}}); err != nil {
			t.Fatal(err)
		}
		if count, err := writer.Reap(ctx, key, 2); err == nil || count != 0 {
			t.Fatalf("a conflicting event published part of the expiry batch: %d (%v)", count, err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
		for _, row := range rows {
			current, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: row.ID, Credential: reconciliationOwner})
			if err != nil || current.Status != "doing" || current.LeaseUntil == nil {
				t.Fatalf("event collision changed task %s before commit: %v", row.ID, err)
			}
		}
		first := eventID{Scope: conflict.Scope, Cursor: before + 1}
		if count, err := events.CountDocuments(ctx, bson.D{{Key: "_id", Value: first}}); err != nil || count != 0 {
			t.Fatalf("first expiry event survived the rolled-back batch: %d (%v)", count, err)
		}
		if _, err := events.DeleteOne(ctx, bson.D{{Key: "_id", Value: conflict}}); err != nil {
			t.Fatal(err)
		}
		if count, err := peer.Reap(ctx, key, 2); err != nil || count != 2 {
			t.Fatalf("the second connection could not release both unchanged leases: %d (%v)", count, err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("lease reaper restores the count after another Agent claims", func(t *testing.T) {
		ctx := t.Context()
		key, rows := mongoDueLeases(t, writer, "reap-committed")
		worker := "fixture-successor-worker-credential"
		_, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: reconciliationOwner,
			ID: "successor-agent", Name: "Successor Agent", Scope: "write", Credential: worker})
		if err != nil {
			t.Fatal(err)
		}
		before := mongoPlanControlCursor(t, peer, key)
		var successor *storage.TaskLease
		var cursorUpdates, eventInserts, taskUpdates atomic.Int64
		monitored, stop := monitorCommitReplyLoss(t, writer, 0, func(_ context.Context, command *event.CommandStartedEvent) {
			switch {
			case command.CommandName == "update" && command.Command.Lookup("update").StringValue() == projectCollection:
				cursorUpdates.Add(1)
			case command.CommandName == "insert" && command.Command.Lookup("insert").StringValue() == eventCollection:
				eventInserts.Add(1)
			case command.CommandName == "update" && command.Command.Lookup("update").StringValue() == taskCollection:
				taskUpdates.Add(1)
			}
		}, func() {
			var err error
			successor, err = peer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: rows[0].ID,
				Credential: worker, RequestID: "expiry-successor"})
			if err != nil || successor == nil || successor.LeaseGeneration != 2 {
				t.Fatalf("peer could not claim the released task: %v", err)
			}
		})
		defer stop()
		count, err := monitored.Reap(ctx, key, 2)
		if err != nil || count != 2 || successor == nil {
			t.Fatalf("lost lease-reap reply did not restore the two-task count: %d (%v)", count, err)
		}
		if cursorUpdates.Load() != 1 || eventInserts.Load() != 1 || taskUpdates.Load() != 1 {
			t.Fatalf("two lease expiries used %d cursor updates, %d event inserts and %d task updates",
				cursorUpdates.Load(), eventInserts.Load(), taskUpdates.Load())
		}
		current, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: successor.TaskID, Credential: worker})
		if err != nil || current.Generation != successor.LeaseGeneration || current.Status != "doing" {
			t.Fatalf("reconciliation changed the successor lease: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 3)
	})
	t.Run("registration sweep restores its count after a separate sweep", func(t *testing.T) {
		ctx := t.Context()
		first, a := mongoDueRegistration(t, writer, "expire-original", 3*time.Minute)
		second, b := mongoDueRegistration(t, writer, "expire-peer", time.Minute)
		before1, before2 := mongoPlanControlCursor(t, peer, first), mongoPlanControlCursor(t, peer, second)
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			for range 10 {
				count, err := peer.ExpireRuntimeRegistrations(ctx, second.Tenant)
				if err != nil || count > 1 {
					t.Fatalf("peer could not expire its separate project: %d (%v)", count, err)
				}
				if count == 1 {
					return
				}
				// Discovery can still see the first project while the injected
				// majority reply has arrived ahead of replication.
				time.Sleep(25 * time.Millisecond)
			}
			t.Fatal("peer could not find its separate project after the first commit")
		})
		defer stop()
		count, err := monitored.ExpireRuntimeRegistrations(ctx, first.Tenant)
		if err != nil || count != 1 {
			t.Fatalf("lost registration-sweep reply did not restore the original count: %d (%v)", count, err)
		}
		for _, target := range []struct {
			key    storage.ProjectKey
			id     string
			cursor int64
		}{{first, a, before1}, {second, b, before2}} {
			if item := mongoRegistrationInboxItem(t, peer, target.key, target.id); item.State != registrationExpired {
				t.Fatal("the sweep did not preserve both independently expired registrations")
			}
			assertMongoWorkerEventDelta(t, peer, target.key, target.cursor, 1)
		}
	})
	t.Run("related peer events cannot confirm a rejected lease sweep", func(t *testing.T) {
		ctx := t.Context()
		key, _ := mongoDueLeases(t, writer, "reap-rejected")
		before := mongoPlanControlCursor(t, peer, key)
		monitored, stop := mongoRejectedExpiryWithPeer(t, writer, func() {
			n, err := peer.Reap(ctx, key, 2)
			if n != 2 || err != nil {
				t.Fatalf("peer could not commit the two expiries: %d (%v)", n, err)
			}
		})
		defer stop()
		count, err := monitored.Reap(ctx, key, 2)
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if count != 0 {
			t.Fatal("rejected batch returned another worker's expiry count")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("related peer events cannot confirm a rejected registration sweep", func(t *testing.T) {
		ctx := t.Context()
		key, id := mongoDueRegistration(t, writer, "expire-rejected", time.Minute)
		before := mongoPlanControlCursor(t, peer, key)
		monitored, stop := mongoRejectedExpiryWithPeer(t, writer, func() {
			n, err := peer.ExpireRuntimeRegistrations(ctx, key.Tenant)
			if n != 1 || err != nil {
				t.Fatalf("peer could not commit the registration expiry: %d (%v)", n, err)
			}
		})
		defer stop()
		count, err := monitored.ExpireRuntimeRegistrations(ctx, key.Tenant)
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if count != 0 || mongoRegistrationInboxItem(t, peer, key, id).State != registrationExpired {
			t.Fatal("the caller treated the peer's registration transition as its own")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
	})
}

func mongoDueLeases(t *testing.T, store *Store, label string) (storage.ProjectKey, []storage.RuntimeTask) {
	t.Helper()
	ctx := t.Context()
	key, rows, worker := mongoWorkerWriteFixture(t, store, label)
	for _, row := range rows {
		claim, err := store.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: row.ID, Credential: worker})
		if err != nil || claim == nil {
			t.Fatalf("could not prepare a fixture lease: %v", err)
		}
	}
	filter := projectTaskFilter(keyForProject(key))
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "value.leaseuntil", Value: time.Now().Add(-time.Minute).UTC()}}}}
	written, err := store.db.Collection(taskCollection).UpdateMany(ctx, filter, update)
	if err != nil || written.MatchedCount != int64(len(rows)) {
		t.Fatalf("could not age the two fixture leases: %v", err)
	}
	return key, rows
}

func mongoDueRegistration(t *testing.T, store *Store, label string, age time.Duration) (storage.ProjectKey, string) {
	t.Helper()
	key, claim := mongoPendingRegistration(t, store, label)
	id := registrationID{Tenant: key.Tenant, Registration: claim.ID}
	expires := time.Now().UTC().Add(-age).Truncate(time.Millisecond)
	fields := bson.D{{Key: "value.expires", Value: expires},
		{Key: "value.created", Value: expires.Add(-storage.EnrollmentLifetime)},
		{Key: "value.updated", Value: expires.Add(-storage.EnrollmentLifetime)}}
	written, err := store.db.Collection(registrationCollection).UpdateByID(t.Context(), id, bson.D{{Key: "$set", Value: fields}})
	if err != nil || written.MatchedCount != 1 {
		t.Fatalf("could not age the fixture registration: %v", err)
	}
	return key, claim.ID
}

func mongoRejectedExpiryWithPeer(t *testing.T, store *Store, afterFailure func()) (*Store, func()) {
	t.Helper()
	config, err := mongoClientOptions(os.Getenv("MANTIS_MONGODB_TEST_URI"))
	if err != nil {
		t.Fatal(err)
	}
	var failed atomic.Bool
	config.SetMonitor(&event.CommandMonitor{
		Failed: func(_ context.Context, command *event.CommandFailedEvent) {
			if command.CommandName == "commitTransaction" {
				failed.Store(true)
			}
		},
		Started: func(_ context.Context, command *event.CommandStartedEvent) {
			if command.CommandName == "find" && failed.CompareAndSwap(true, false) {
				afterFailure()
			}
		},
	})
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { disconnectMongo(t.Context(), client) })
	monitored := *store
	monitored.db = client.Database(store.db.Name(), options.Database().SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()))
	return &monitored, rejectPlanControlCommit(t, store)
}
