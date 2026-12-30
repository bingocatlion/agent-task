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
