// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoExecutionTimingEmptyAndCancelled(t *testing.T) {
	got, err := readRunTimingEventsByRun(t.Context(), nil, nil)
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty timing read = %v, %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := readRunTimingEventsByRun(ctx, nil, []string{"a"}); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled timing read = %v, %v", got, err)
	}
}

func TestMongoExecutionTimingBatchAndDetail(t *testing.T) {
	var finds atomic.Int32
	ctx, repo := testRepo(t, &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		if e.CommandName == "find" && e.Command.Lookup("find").StringValue() == runEntries {
			finds.Add(1)
		}
	}})
	seed := fixtureRun("observe", "a")
	seed.CreatedAt = seed.CreatedAt.Add(-time.Minute)
	for i := range seed.Events {
		seed.Events[i].Timestamp = seed.CreatedAt
	}
	if _, fresh, err := repo.createDispatchedRunWithPolicy(ctx, seed, fixtureDispatch("observe", seed.ID), fixturePolicy("platform", 0)); err != nil || !fresh {
		t.Fatalf("create timing fixture: fresh=%v err=%v", fresh, err)
	}
	at := seed.CreatedAt.Add(time.Second)
	want := []domain.RunEvent{
		{RunID: "a", NodeID: "build", Type: "node.started", Timestamp: at},
		{RunID: "a", NodeID: "build", Type: "node.failed", Timestamp: at.Add(time.Second)},
		{RunID: "a", NodeID: "build", Type: "node.started", Timestamp: at.Add(time.Second)},
		{RunID: "a", NodeID: "build", Type: "node.succeeded", Timestamp: at.Add(3 * time.Second)},
	}
	for range maxTimelinePageSize {
		want = append(want, domain.RunEvent{RunID: "a", Type: "run.paused", Timestamp: at.Add(4 * time.Second)})
	}
	other := domain.RunEvent{RunID: "z", NodeID: "check", Type: "gate.waiting", Timestamp: at}
	// The timing projection must not require a decodable event payload.
	entry := func(position int64, ev domain.RunEvent) runEntry {
		return runEntry{RunID: ev.RunID, Kind: eventEntry, Position: position, Timeline: timelineFor(ev), Payload: []byte("invalid")}
	}
	docs := []any{
		entry(10, other),
		entry(11, domain.RunEvent{RunID: "z", Type: "node.started"}),
		entry(12, domain.RunEvent{RunID: "z", Type: "run.resumed", Timestamp: at}),
		bson.M{"run_id": "outside", "kind": eventEntry, "position": 10, "timeline": bson.M{"event_type": "node.started", "event_ns": "bad"}},
	}
	for i := len(want) - 1; i >= 0; i-- {
		docs = append(docs, entry(int64(i+10), want[i]))
	}
	collection := repo.db.Collection(runEntries)
	if _, err := collection.InsertMany(ctx, docs); err != nil {
		t.Fatal(err)
	}
	ids := []string{"z", "a"}
	for i := range projectReadBatchSize {
		ids = append(ids, fmt.Sprintf("missing-%d", i))
	}
	ids = append(ids, "a")
	finds.Store(0)
	got, err := readRunTimingEventsByRun(ctx, collection, ids)
	if err != nil || len(got) != 2 || !slices.Equal(got["a"], want) || !slices.Equal(got["z"], []domain.RunEvent{other}) {
		t.Fatalf("timing events by run: runs=%d a=%d z=%v err=%v", len(got), len(got["a"]), got["z"], err)
	}
	if n := finds.Load(); n != 2 {
		t.Fatalf("expected two bounded timing queries, got %d", n)
	}
	for name, read := range map[string]func(string) (domain.Run, bool){"detail": repo.RunView, "stream": repo.RunStreamView} {
		view, ok := read(seed.ID)
		if !ok || view.Timing == nil || view.Timing.ExecutionMs != 3000 || view.Events != nil {
			t.Fatalf("%s: ok=%v timing=%+v events=%v", name, ok, view.Timing, view.Events)
		}
	}
	if got, err := readRunTimingEventsByRun(ctx, collection, []string{"a", "outside"}); err == nil || got != nil {
		t.Fatalf("malformed in-scope timing: runs=%d err=%v", len(got), err)
	}
}
