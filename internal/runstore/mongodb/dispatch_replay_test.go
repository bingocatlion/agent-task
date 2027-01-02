// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoExecutionIndexedDispatchReplay(t *testing.T) {
	var active atomic.Bool
	var aggregates, finds atomic.Int32
	monitor := &event.CommandMonitor{Started: func(_ context.Context, command *event.CommandStartedEvent) {
		if !active.Load() {
			return
		}
		switch command.CommandName {
		case "aggregate":
			if command.Command.Lookup("aggregate").StringValue() == dispatchKeys {
				aggregates.Add(1)
			}
		case "find":
			name := command.Command.Lookup("find").StringValue()
			if name == dispatchKeys || name == dispatchCommands {
				finds.Add(1)
			}
		}
	}}
	ctx, repo := testRepo(t, monitor)
	if !repo.indexedReplay {
		t.Skip("the indexed replay command is enabled for MongoDB 8.0")
	}

	project, key := "replay-project", "shared-key"
	dispatch := fixtureDispatch(project, key)
	dispatch.Fingerprint = "derived"
	run, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(project, "first-run"), dispatch, fixturePolicy("platform", 0))
	if err != nil || !created {
		t.Fatalf("create replay fixture: created=%t err=%v", created, err)
	}
	foreign := fixtureDispatch("other-project", key)
	if _, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(foreign.ProjectID, "other-run"), foreign, fixturePolicy("platform", 0)); err != nil || !created {
		t.Fatalf("create independent key fixture: created=%t err=%v", created, err)
	}
	id := dispatchID{ProjectID: project, Key: key}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "fingerprint", Value: "canonical"}}}}
	if _, err := repo.db.Collection(dispatchCommands).UpdateOne(ctx, idFilter(id), update); err != nil {
		t.Fatal(err)
	}

	replay := func(key, fingerprint string) (string, error) {
		t.Helper()
		aggregates.Store(0)
		finds.Store(0)
		active.Store(true)
		saved, err := repo.RunForDispatch(project, key, fingerprint)
		active.Store(false)
		if aggregates.Load() != 1 || finds.Load() != 0 {
			t.Fatalf("expected one replay lookup command: aggregate=%d find=%d", aggregates.Load(), finds.Load())
		}
		return saved.ID, err
	}
	if got, err := replay(key, "derived"); err != nil || got != run.ID {
		t.Fatalf("derived replay did not take precedence: %q %v", got, err)
	}
	if _, err := replay(key, "canonical"); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("conflicting fingerprint did not use the derived entry: %v", err)
	}
	if _, err := repo.db.Collection(dispatchKeys).DeleteOne(ctx, idFilter(id)); err != nil {
		t.Fatal(err)
	}
	if got, err := replay(key, "canonical"); err != nil || got != run.ID {
		t.Fatalf("canonical replay did not work during rebuild: %q %v", got, err)
	}
	if _, err := repo.db.Collection(dispatchCommands).DeleteOne(ctx, idFilter(id)); err != nil {
		t.Fatal(err)
	}
	if _, err := replay(key, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("missing replay did not remain scoped to the project: %v", err)
	}
}

func TestMongoExecutionReplayPinsSnapshotAcrossRunDeletion(t *testing.T) {
	type replayRead struct {
		collection string
		concern    string
		at         bson.Timestamp
		inTxn      bool
	}
	var active atomic.Bool
	var reads []replayRead
	var commits, aborts int
	var lookupRequestID int64
	var lookupAt bson.Timestamp
	var afterLookup func() error
	var deleteErr error
	monitor := &event.CommandMonitor{
		Started: func(_ context.Context, command *event.CommandStartedEvent) {
			if !active.Load() {
				return
			}
			switch command.CommandName {
			case "commitTransaction":
				commits++
			case "abortTransaction":
				aborts++
			case "aggregate", "find":
				collection, _ := command.Command.Lookup(command.CommandName).StringValueOK()
				concern, _ := command.Command.Lookup("readConcern").DocumentOK()
				level, _ := concern.Lookup("level").StringValueOK()
				seconds, increment, _ := concern.Lookup("atClusterTime").TimestampOK()
				_, inTxn := command.Command.Lookup("autocommit").BooleanOK()
				reads = append(reads, replayRead{collection, level, bson.Timestamp{T: seconds, I: increment}, inTxn})
				if collection == dispatchKeys {
					lookupRequestID = command.RequestID
				}
			}
		},
		Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
			if !active.Load() || afterLookup == nil || command.CommandName != "aggregate" || command.RequestID != lookupRequestID {
				return
			}
			cursor, _ := command.Reply.Lookup("cursor").DocumentOK()
			seconds, increment, ok := cursor.Lookup("atClusterTime").TimestampOK()
			if !ok {
				seconds, increment, _ = command.Reply.Lookup("atClusterTime").TimestampOK()
			}
			lookupAt = bson.Timestamp{T: seconds, I: increment}
			// The concurrent writer uses its own transaction and session.
			active.Store(false)
			deleteErr = afterLookup()
			afterLookup = nil
			active.Store(true)
		},
	}
	ctx, repo := testRepo(t, monitor)
	if !repo.snapshotRead || !repo.indexedReplay {
		t.Skip("requires MongoDB 8.0 indexed replay and snapshot sessions")
	}
	const project, key = "snapshot-replay-project", "snapshot-replay-key"
	dispatch := fixtureDispatch(project, key)
	run, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(project, "snapshot-replay-run"), dispatch, fixturePolicy("platform", 0))
	if err != nil || !created {
		t.Fatalf("create replay fixture: created=%t err=%v", created, err)
	}
	run.Status = "succeeded"
	if err := repo.PutRun(run); err != nil {
		t.Fatalf("settle replay fixture: %v", err)
	}

	legacy := newRunsRepo(repo.db, executionReplicaPrimary{})
	active.Store(true)
	old, err := legacy.RunForDispatch(project, key, dispatch.Fingerprint)
	active.Store(false)
	if err != nil || old.ID != run.ID || commits != 1 || aborts != 0 || len(reads) == 0 || !reads[0].inTxn {
		t.Fatalf("legacy read did not use a transaction: err=%v reads=%v commits=%d aborts=%d", err, reads, commits, aborts)
	}

	reads, commits, aborts = nil, 0, 0
	active.Store(true)
	_, err = repo.RunForDispatch(project, "missing", dispatch.Fingerprint)
	active.Store(false)
	if !errors.Is(err, runstore.ErrRunDispatchNotFound) || commits != 0 || aborts != 0 ||
		len(reads) != 1 || reads[0] != (replayRead{collection: dispatchKeys, concern: "snapshot"}) {
		t.Fatalf("miss should use just one snapshot aggregate: err=%v reads=%v commits=%d aborts=%d", err, reads, commits, aborts)
	}

	reads = nil
	afterLookup = func() error { return repo.DeleteRun(run.ID) }
	active.Store(true)
	replayed, err := repo.RunForDispatch(project, key, dispatch.Fingerprint)
	active.Store(false)
	if deleteErr != nil || afterLookup != nil || err != nil || !sameRun(replayed, old) {
		t.Fatalf("replay mixed its snapshot with the concurrent delete: err=%v deleteErr=%v", err, deleteErr)
	}
	if lookupAt == (bson.Timestamp{}) || commits != 0 || aborts != 0 ||
		len(reads) != 3 || reads[0] != (replayRead{collection: dispatchKeys, concern: "snapshot"}) ||
		reads[1] != (replayRead{collection: runSnapshots, concern: "snapshot", at: lookupAt}) ||
		reads[2] != (replayRead{collection: runEntries, concern: "snapshot", at: lookupAt}) {
		t.Fatalf("replay did not pin the aggregate snapshot: at=%v reads=%v commits=%d aborts=%d", lookupAt, reads, commits, aborts)
	}
	if _, err := repo.RunForDispatch(project, key, dispatch.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("fresh replay did not observe the settled deletion: %v", err)
	}
}
