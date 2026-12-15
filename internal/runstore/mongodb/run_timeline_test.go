// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/observability"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoExecutionTimelineLogCursorsAndStreamView(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	seed := fixtureRun("observe", "log-cursors")
	// The run is open, so SQL/Go timing clips its intervals at the read time.
	seed.CreatedAt = seed.CreatedAt.Add(-10 * time.Second)
	for i := range seed.Events {
		seed.Events[i].Timestamp = seed.CreatedAt
	}
	run, fresh, err := repo.createDispatchedRunWithPolicy(ctx, seed, fixtureDispatch("observe", seed.ID), fixturePolicy("platform", 0))
	if err != nil || !fresh {
		t.Fatalf("create run with historical timing: fresh=%v error=%v", fresh, err)
	}
	const recordCount = 207
	for i := 1; i <= recordCount; i++ {
		node := "build"
		if i%2 == 0 {
			node = "check"
		}
		run.Logs = append(run.Logs, domain.LogRecord{
			ID: fmt.Sprintf("log-%d", i), Sequence: int64(i), Body: fmt.Sprintf("log body %d", i),
			Context: domain.TelemetryContext{RunID: run.ID, NodeID: node},
		})
		run.Telemetry = append(run.Telemetry, domain.TelemetryEvent{
			ID: fmt.Sprintf("observation-%d", i), RunID: run.ID, NodeID: node, Sequence: int64(i), Category: "tool",
		})
	}
	run.LogSequence, run.TelemetrySequence = recordCount, recordCount
	node := run.Nodes["build"]
	node.Output = strings.Repeat("界", 3000)
	node.Error = strings.Repeat("误", 1500)
	node.Feedback = strings.Repeat("复", 900)
	node.Activity = strings.Repeat("作", 400)
	run.Artifacts = []domain.Artifact{{ID: "summary", Name: "summary.txt", Content: strings.Repeat("content", 5000)}}
	start := run.CreatedAt.Add(time.Second)
	run.Events = append(run.Events,
		domain.RunEvent{ID: "node-start", RunID: run.ID, NodeID: "build", Type: "node.started", Timestamp: start},
		domain.RunEvent{ID: "node-finish", RunID: run.ID, NodeID: "build", Type: "node.succeeded", Timestamp: start.Add(2 * time.Second)},
	)
	if err := repo.PutRun(run); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		after     int64
		before    int64
		afterSet  bool
		beforeSet bool
		want      []int64
		more      bool
	}{
		{name: "newest", want: []int64{205, 207}, more: true},
		{name: "earlier filtered page", before: 205, beforeSet: true, want: []int64{201, 203}, more: true},
		{name: "forward", after: 203, afterSet: true, want: []int64{205, 207}},
		{name: "explicit zero", afterSet: true, want: []int64{1, 3}, more: true},
		{name: "exhausted", after: 207, afterSet: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			page, err := repo.QueryRunLogs(run.ID, "build", tc.after, tc.before, tc.afterSet, tc.beforeSet, 2)
			if err != nil {
				t.Fatal(err)
			}
			assertTimelinePage(t, logSequences(page.Logs), page.Sequence, page.NextBefore, page.NextAfter, page.HasMore, tc.want, recordCount, tc.more)
		})
	}
	largest, err := repo.QueryRunLogs(run.ID, "", 0, 0, false, false, 900)
	if err != nil || len(largest.Logs) != 200 || largest.NextBefore != 8 || largest.NextAfter != recordCount || !largest.HasMore {
		t.Fatalf("bounded newest log page: length=%d before=%d after=%d more=%v error=%v",
			len(largest.Logs), largest.NextBefore, largest.NextAfter, largest.HasMore, err)
	}
	dump, err := repo.DumpRunLogs(run.ID, "check")
	if err != nil || len(dump) != 103 || dump[0].Sequence != 2 || dump[len(dump)-1].Sequence != 206 {
		t.Fatalf("filtered log dump returned %d records: %v", len(dump), err)
	}
	revision, ok := repo.RunRevision(run.ID)
	if !ok || revision != run.Revision+1 || !repo.RunExists(run.ID) {
		t.Fatalf("timeline revision lookup = %d, found=%v", revision, ok)
	}
	if _, ok := repo.RunRevision("missing-run"); ok || repo.RunExists("missing-run") {
		t.Fatal("timeline reported a missing run as present")
	}

	view, ok := repo.RunStreamView(run.ID)
	if !ok || len(view.Logs) != 80 || len(view.Telemetry) != 80 ||
		view.Logs[0].Sequence != 128 || view.Logs[79].Sequence != recordCount ||
		view.Telemetry[0].Sequence != 128 || view.Telemetry[79].Sequence != recordCount ||
		view.LogSequence != recordCount || view.TelemetrySequence != recordCount {
		t.Fatalf("stream window mismatch: found=%v logs=%d telemetry=%d", ok, len(view.Logs), len(view.Telemetry))
	}
	if len(view.Artifacts) != 1 || view.Artifacts[0].ID != "summary" || view.Artifacts[0].Content != "" ||
		view.Artifacts[0].Size != int64(len(run.Artifacts[0].Content)) {
		t.Fatal("stream view did not retain artifact metadata without body")
	}
	if streamed := view.Nodes["build"]; streamed == nil || streamed.Output != strings.Repeat("界", 2501) ||
		streamed.Error != strings.Repeat("误", 1201) || streamed.Feedback != strings.Repeat("复", 801) ||
		streamed.Activity != strings.Repeat("作", 301) {
		t.Fatal("stream view did not preserve the bounded UTF-8 node fields")
	}
	if view.Timing == nil || view.Timing.ExecutionMs != 2000 {
		t.Fatalf("stream view did not preserve execution timing: %+v", view.Timing)
	}
	state, ok := repo.RunState(run.ID)
	if !ok || state.Nodes["build"] == nil || state.Nodes["build"].Output != node.Output || len(state.Artifacts) != 1 ||
		state.Artifacts[0].Content != run.Artifacts[0].Content {
		t.Fatal("stream trimming changed the execution snapshot")
	}
}

func TestMongoExecutionTimelineTelemetryAdapterViews(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	run := createTransferRun(t, ctx, repo, "observe", "adapter-views")
	run.Telemetry = []domain.TelemetryEvent{
		observation(run.ID, "build", 1, observability.AdapterHooks, "tool"),
		observation(run.ID, "build", 2, observability.AdapterLegacyHooks, "tool"),
		observation(run.ID, "build", 3, observability.AdapterOTEL, "tool"),
		observation(run.ID, "check", 4, observability.AdapterLegacyOTEL, "tool"),
		observation(run.ID, "build", 5, observability.AdapterLive, "model"),
		observation(run.ID, "build", 6, "", "verification"),
		observation(run.ID, "check", 7, "agentflow-control-plane", "tool"),
	}
	run.TelemetrySequence = int64(len(run.Telemetry))
	if err := repo.PutRun(run); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name      string
		adapter   string
		node      string
		after     int64
		before    int64
		afterSet  bool
		beforeSet bool
		limit     int
		want      []int64
		more      bool
	}{
		{name: "all", adapter: "all", limit: 20, want: []int64{1, 2, 3, 4, 5, 6, 7}},
		{name: "hooks and legacy hooks", adapter: "hooks", limit: 20, want: []int64{1, 2}},
		{name: "otel and legacy otel", adapter: "otel", limit: 20, want: []int64{3, 4}},
		{name: "exact adapter", adapter: observability.AdapterLegacyHooks, limit: 20, want: []int64{2}},
		{name: "legacy events with no adapter stay live", adapter: "live", node: "build", limit: 20, want: []int64{5, 6}},
		{name: "before", adapter: "live", before: 7, beforeSet: true, limit: 1, want: []int64{6}, more: true},
		{name: "after", adapter: "hooks", node: "build", after: 1, afterSet: true, limit: 2, want: []int64{2}},
		{name: "no matching adapter on node", adapter: "hooks", node: "check", limit: 20},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			page, err := repo.QueryRunTelemetry(run.ID, tc.node, tc.adapter, tc.after, tc.before, tc.afterSet, tc.beforeSet, tc.limit)
			if err != nil {
				t.Fatal(err)
			}
			assertTimelinePage(t, telemetrySequences(page.Events), page.Sequence, page.NextBefore, page.NextAfter, page.HasMore, tc.want, 7, tc.more)
		})
	}
	if !repo.TelemetryEventExists(run.ID, run.Telemetry[1].ID) || repo.TelemetryEventExists("missing-run", run.Telemetry[1].ID) ||
		repo.TelemetryEventExists(run.ID, "missing-event") {
		t.Fatal("telemetry key lookup did not preserve run scope")
	}
	tools, err := repo.SOPDetectionTools(run.ID, 3)
	if got := telemetrySequences(tools); err != nil || !slices.Equal(got, []int64{7, 4, 3}) {
		t.Fatalf("latest tool-only telemetry = %v: %v", got, err)
	}
}

func TestMongoExecutionV3BackfillResumesAndPreservesExistingTimeline(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	migrations, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if err := installMigrations(ctx, db, migrations[:2]); err != nil {
		t.Fatal(err)
	}
	history, err := readHistory(ctx, db, migrations[:2])
	if err != nil {
		t.Fatal(err)
	}
	legacy := &RunsRepo{db: db}
	run := createTransferRun(t, ctx, legacy, "observe", "timeline-v2")
	run.Nodes["build"].Output = strings.Repeat("界", 3000)
	run.LogSequence, run.TelemetrySequence = 11, 27
	run.Logs = []domain.LogRecord{{
		ID: "legacy-log", Sequence: 11, Body: "kept from version 2", Context: domain.TelemetryContext{NodeID: "build"},
	}}
	run.Telemetry = []domain.TelemetryEvent{observation(run.ID, "build", 27, observability.AdapterLegacyHooks, "tool")}
	if err := legacy.PutRun(run); err != nil {
		t.Fatal(err)
	}
	unsetTimeline := bson.D{{Key: "$unset", Value: bson.D{{Key: "timeline", Value: 1}}}}
	if _, err := db.Collection(runSnapshots).UpdateOne(ctx, idFilter(run.ID), unsetTimeline); err != nil {
		t.Fatal(err)
	}
	unsetEntryProjections := bson.D{{Key: "$unset", Value: bson.D{{Key: "timeline", Value: 1}, {Key: "stream_node", Value: 1}}}}
	entries := db.Collection(runEntries)
	if _, err := entries.UpdateMany(ctx, bson.D{{Key: "run_id", Value: run.ID}}, unsetEntryProjections); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRunsRepo(ctx, db); err == nil || !strings.Contains(err.Error(), "version 3 is pending") {
		t.Fatalf("open allowed old catalog before its backfill: %v", err)
	}

	source := runKindFilter(run.ID, telemetryEntry)
	var original runEntry
	if err := entries.FindOne(ctx, source).Decode(&original); err != nil {
		t.Fatal(err)
	}
	// Invalidate the source of one derived row so application of v3 stops
	// after some earlier records may have been backfilled.
	if _, err := entries.UpdateOne(ctx, source, setFields(bson.D{{Key: "payload", Value: []byte("{")}})); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err == nil {
		t.Fatal("migration ignored an unreadable legacy timeline payload")
	}
	requireCount(t, ctx, db.Collection(schemaHistory), idFilter(3), 0)
	if _, err := OpenRunsRepo(ctx, db); err == nil || !strings.Contains(err.Error(), "version 3 is pending") {
		t.Fatalf("failed backfill allowed the repository to open: %v", err)
	}
	if _, err := entries.UpdateOne(ctx, source, setFields(bson.D{{Key: "payload", Value: original.Payload}})); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatalf("resume backfill: %v", err)
	}
	upgraded, err := readHistory(ctx, db, migrations)
	if err != nil || len(upgraded) != schemaVersion || !slices.Equal(history, upgraded[:2]) {
		t.Fatalf("migration rewrote earlier history: before %+v after %+v error %v", history, upgraded, err)
	}
	repo, err := OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	logs, err := repo.QueryRunLogs(run.ID, "build", 0, 0, false, false, 10)
	if err != nil || len(logs.Logs) != 1 || logs.Logs[0].Body != "kept from version 2" || logs.Sequence != 11 {
		t.Fatalf("upgraded log view: %+v %v", logs, err)
	}
	adapted, err := repo.QueryRunTelemetry(run.ID, "build", "hooks", 0, 0, false, false, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertTimelinePage(t, telemetrySequences(adapted.Events), adapted.Sequence, adapted.NextBefore, adapted.NextAfter, adapted.HasMore, []int64{27}, 27, false)
	view, ok := repo.RunStreamView(run.ID)
	if !ok || view.Nodes["build"] == nil || view.Nodes["build"].Output != strings.Repeat("界", 2501) ||
		view.Revision != run.Revision+1 || len(view.Logs) != 1 || len(view.Telemetry) != 1 {
		t.Fatal("backfill did not rebuild the stream payload and counters")
	}
	var persisted runEntry
	if err := entries.FindOne(ctx, source).Decode(&persisted); err != nil || !bytes.Equal(original.Payload, persisted.Payload) {
		t.Fatalf("backfill changed the original telemetry payload: %v", err)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	replayed, err := readHistory(ctx, db, migrations)
	if err != nil || !slices.Equal(upgraded, replayed) {
		t.Fatalf("repeated migration changed history: %+v %v", replayed, err)
	}
}

func observation(runID, nodeID string, sequence int64, adapter, category string) domain.TelemetryEvent {
	return domain.TelemetryEvent{
		ID: fmt.Sprintf("observation-%d", sequence), RunID: runID, NodeID: nodeID, Sequence: sequence,
		Source: domain.TelemetrySource{Adapter: adapter}, Category: category,
	}
}

func logSequences(records []domain.LogRecord) []int64 {
	out := make([]int64, 0, len(records))
	for _, record := range records {
		out = append(out, record.Sequence)
	}
	return out
}

func telemetrySequences(records []domain.TelemetryEvent) []int64 {
	out := make([]int64, 0, len(records))
	for _, record := range records {
		out = append(out, record.Sequence)
	}
	return out
}

func assertTimelinePage(t *testing.T, got []int64, watermark, before, after int64, more bool, want []int64, wantWatermark int64, wantMore bool) {
	t.Helper()
	var wantBefore, wantAfter int64
	if len(want) > 0 {
		wantBefore, wantAfter = want[0], want[len(want)-1]
	}
	if !slices.Equal(got, want) || watermark != wantWatermark || before != wantBefore || after != wantAfter || more != wantMore {
		t.Fatalf("page sequences=%v watermark=%d before=%d after=%d more=%v; want %v %d %d %d %v",
			got, watermark, before, after, more, want, wantWatermark, wantBefore, wantAfter, wantMore)
	}
}
