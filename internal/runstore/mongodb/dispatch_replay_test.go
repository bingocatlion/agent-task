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

func TestMongoExecutionReplayBeforeDispatchKeepsAuthoritativeHit(t *testing.T) {
	type replayRead struct {
		collection string
		concern    string
		inTxn      bool
	}
	var active atomic.Bool
	var reads []replayRead
	var commits, aborts int
	var lookupRequestID int64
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
				_, inTxn := command.Command.Lookup("autocommit").BooleanOK()
				reads = append(reads, replayRead{collection, level, inTxn})
				if collection == dispatchKeys && !inTxn {
					lookupRequestID = command.RequestID
				}
			}
		},
		Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
			if !active.Load() || afterLookup == nil || command.CommandName != "aggregate" || command.RequestID != lookupRequestID {
				return
			}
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

	probe := replayRead{collection: dispatchKeys, concern: "snapshot"}
	active.Store(true)
	_, err = repo.ReplayBeforeDispatch(ctx, fixtureDispatch(project, "missing"))
	active.Store(false)
	if !errors.Is(err, runstore.ErrRunDispatchNotFound) || commits != 0 || aborts != 0 ||
		len(reads) != 1 || reads[0] != probe {
		t.Fatalf("miss should use just one snapshot aggregate: err=%v reads=%v commits=%d aborts=%d", err, reads, commits, aborts)
	}

	reads = nil
	active.Store(true)
	old, err := repo.RunForDispatch(project, key, dispatch.Fingerprint)
	active.Store(false)
	if err != nil || old.ID != run.ID || commits != 1 || aborts != 0 ||
		len(reads) != 3 || !reads[0].inTxn {
		t.Fatalf("direct lookup did not use the original transaction: err=%v reads=%v commits=%d aborts=%d", err, reads, commits, aborts)
	}

	reads, commits, aborts = nil, 0, 0
	active.Store(true)
	replayed, err := repo.ReplayBeforeDispatch(ctx, dispatch)
	active.Store(false)
	if err != nil || !sameRun(replayed, old) || commits != 1 || aborts != 0 ||
		len(reads) != 4 || reads[0] != probe || !reads[1].inTxn {
		t.Fatalf("hit was not confirmed by majority commit: err=%v reads=%v commits=%d aborts=%d", err, reads, commits, aborts)
	}

	reads, commits, aborts = nil, 0, 0
	afterLookup = func() error { return repo.DeleteRun(run.ID) }
	active.Store(true)
	replayed, err = repo.ReplayBeforeDispatch(ctx, dispatch)
	active.Store(false)
	if deleteErr != nil || afterLookup != nil || !errors.Is(err, runstore.ErrRunDispatchDeleted) || replayed.ID != "" ||
		commits != 0 || aborts != 1 || len(reads) != 3 || reads[0] != probe || !reads[1].inTxn {
		t.Fatalf("preflight returned the deleted run: err=%v delete=%v reads=%v commits=%d aborts=%d", err, deleteErr, reads, commits, aborts)
	}
}
