// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"context"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

type runStreamPositionFixture struct {
	runstore.Timeline
	ctx       context.Context
	probes    chan chan runstore.StreamPosition
	snapshots chan domain.Run
}

func (f runStreamPositionFixture) ReadRunStreamPosition(ctx context.Context, _ string) (runstore.StreamPosition, bool, error) {
	response := make(chan runstore.StreamPosition, 1)
	select {
	case f.probes <- response:
	case <-ctx.Done():
		return runstore.StreamPosition{}, false, ctx.Err()
	}
	select {
	case pos := <-response:
		return pos, true, nil
	case <-ctx.Done():
		return runstore.StreamPosition{}, false, ctx.Err()
	}
}

func (f runStreamPositionFixture) RunStreamView(_ string) (domain.Run, bool) {
	select {
	case run := <-f.snapshots:
		return run, true
	case <-f.ctx.Done():
		return domain.Run{}, false
	}
}

func TestSubscriptionObservesIndependentRunStreamPosition(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	fixture := runStreamPositionFixture{ctx: ctx, probes: make(chan chan runstore.StreamPosition), snapshots: make(chan domain.Run, 1)}
	e := &Engine{timelineStore: fixture, subs: make(map[string]map[chan domain.Run]struct{})}
	initial := domain.Run{ID: "independent-timeline", Revision: 4, LogSequence: 5, TelemetrySequence: 10}
	fixture.snapshots <- initial
	updates, cancel, err := e.Subscribe(initial.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()

	readUpdate := func() domain.Run {
		t.Helper()
		select {
		case run := <-updates:
			return run
		case <-ctx.Done():
			t.Fatal("timed out waiting for the next run snapshot")
			return domain.Run{}
		}
	}
	probe := func(logs, telemetry int64) {
		t.Helper()
		select {
		case reply := <-fixture.probes:
			reply <- runstore.StreamPosition{Revision: initial.Revision, LogSequence: logs, TelemetrySequence: telemetry}
		case <-ctx.Done():
			t.Fatal("subscription stopped polling the run position")
		}
	}

	if got := readUpdate(); got.LogSequence != 5 || got.TelemetrySequence != 10 {
		t.Fatalf("invalid initial snapshot: %+v", got)
	}
	probe(5, 10) // Idle: the next probe proceeds without a full snapshot.
	probe(6, 10)
	fixture.snapshots <- initial // A snapshot without actual progress cannot advance the cursor.
	probe(6, 10)
	select {
	case <-updates:
		t.Fatal("republished the unchanged snapshot after a newer probe")
	default:
	}
	logs := initial
	logs.LogSequence = 7 // The snapshot sees another append during the probe.
	logs.Logs = []domain.LogRecord{{Sequence: 7, Body: "live Runner output"}}
	fixture.snapshots <- logs
	if got := readUpdate(); got.Revision != initial.Revision || got.LogSequence != 7 || len(got.Logs) != 1 {
		t.Fatalf("log-only progress missed: %+v", got)
	}
	probe(7, 10) // After publishing, poll from the actual snapshot, not the probe.
	probe(7, 11)
	telemetry := logs
	telemetry.TelemetrySequence = 11
	telemetry.Telemetry = []domain.TelemetryEvent{{Sequence: 11, Name: "tool.call"}}
	fixture.snapshots <- telemetry
	if got := readUpdate(); got.Revision != initial.Revision || got.TelemetrySequence != 11 || len(got.Telemetry) != 1 {
		t.Fatalf("telemetry-only progress missed: %+v", got)
	}
}
