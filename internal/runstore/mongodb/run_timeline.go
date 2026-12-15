// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/observability"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ runstore.Timeline = (*RunsRepo)(nil)

const (
	defaultTimelinePageSize = 100
	maxTimelinePageSize     = 200
	maxTimelineLogDump      = 20000
	streamTimelineSize      = 80
)

func (r *RunsRepo) RunExists(id string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	projection := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	return r.db.Collection(runSnapshots).FindOne(ctx, idFilter(id), projection).Err() == nil
}

func (r *RunsRepo) RunRevision(id string) (int, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	counters, err := r.readTimelineCounters(ctx, id)
	return counters.Revision, err == nil
}

func (r *RunsRepo) readTimelineCounters(ctx context.Context, id string) (timelineCounters, error) {
	var row struct {
		Timeline *timelineCounters `bson:"timeline"`
	}
	projection := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 0}, {Key: "timeline", Value: 1}})
	err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(id), projection).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return timelineCounters{}, errRunNotFound
	}
	if err != nil {
		return timelineCounters{}, err
	}
	if row.Timeline == nil {
		return timelineCounters{}, fmt.Errorf("missing MongoDB timeline counters for run %q", id)
	}
	return *row.Timeline, nil
}

func (r *RunsRepo) TelemetryEventExists(runID, eventID string) bool {
	runID, eventID = strings.TrimSpace(runID), strings.TrimSpace(eventID)
	if runID == "" || eventID == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := append(runKindFilter(runID, telemetryEntry), bson.E{Key: "key", Value: eventID})
	projection := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	return r.db.Collection(runEntries).FindOne(ctx, filter, projection).Err() == nil
}

func (r *RunsRepo) QueryRunLogs(runID, nodeID string, after, before int64, afterSet, beforeSet bool, limit int) (runstore.LogPage, error) {
	filter := timelineNodeFilter(runKindFilter(runID, logEntry), nodeID)
	window := timelineWindow{after: after, before: before, afterSet: afterSet, beforeSet: beforeSet, limit: limit}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (runstore.LogPage, error) {
		counters, err := r.readTimelineCounters(ctx, runID)
		if err != nil {
			return runstore.LogPage{}, err
		}
		records, more, err := timelinePage[domain.LogRecord](ctx, r.db.Collection(runEntries), filter, window)
		if err != nil {
			return runstore.LogPage{}, err
		}
		page := runstore.LogPage{Logs: records, Sequence: counters.Log, HasMore: more}
		if len(records) > 0 {
			page.NextBefore, page.NextAfter = records[0].Sequence, records[len(records)-1].Sequence
		}
		return page, nil
	})
}

func (r *RunsRepo) QueryRunTelemetry(runID, nodeID, adapter string, after, before int64, afterSet, beforeSet bool, limit int) (runstore.TelemetryPage, error) {
	filter := timelineNodeFilter(runKindFilter(runID, telemetryEntry), nodeID)
	filter = timelineAdapterFilter(filter, adapter)
	window := timelineWindow{after: after, before: before, afterSet: afterSet, beforeSet: beforeSet, limit: limit}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (runstore.TelemetryPage, error) {
		counters, err := r.readTimelineCounters(ctx, runID)
		if err != nil {
			return runstore.TelemetryPage{}, err
		}
		records, more, err := timelinePage[domain.TelemetryEvent](ctx, r.db.Collection(runEntries), filter, window)
		if err != nil {
			return runstore.TelemetryPage{}, err
		}
		page := runstore.TelemetryPage{Events: records, Sequence: counters.Telemetry, HasMore: more}
		if len(records) > 0 {
			page.NextBefore, page.NextAfter = records[0].Sequence, records[len(records)-1].Sequence
		}
		return page, nil
	})
}

func (r *RunsRepo) DumpRunLogs(runID, nodeID string) ([]domain.LogRecord, error) {
	filter := timelineNodeFilter(runKindFilter(runID, logEntry), nodeID)
	filter = append(filter, bson.E{Key: "position", Value: bson.D{{Key: "$gt", Value: int64(0)}}})
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) ([]domain.LogRecord, error) {
		if _, err := r.readTimelineCounters(ctx, runID); err != nil {
			return nil, err
		}
		return timelineRecords[domain.LogRecord](ctx, r.db.Collection(runEntries), filter, 1, maxTimelineLogDump)
	})
}

func (r *RunsRepo) SOPDetectionTools(runID string, limit int) ([]domain.TelemetryEvent, error) {
	if limit == 0 {
		return []domain.TelemetryEvent{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := append(runKindFilter(runID, telemetryEntry), bson.E{Key: "timeline.category", Value: "tool"})
	records, err := timelineRecords[domain.TelemetryEvent](ctx, r.db.Collection(runEntries), filter, -1, limit)
	if records == nil && err == nil {
		records = []domain.TelemetryEvent{}
	}
	return records, err
}

type timelineWindow struct {
	after, before       int64
	afterSet, beforeSet bool
	limit               int
}

func timelinePage[T any](ctx context.Context, collection *mongo.Collection, filter bson.D, window timelineWindow) ([]T, bool, error) {
	limit := window.limit
	if limit <= 0 {
		limit = defaultTimelinePageSize
	}
	limit = min(limit, maxTimelinePageSize)
	order := -1
	if window.afterSet {
		filter = append(filter, bson.E{Key: "position", Value: bson.D{{Key: "$gt", Value: window.after}}})
		order = 1
	} else if window.beforeSet && window.before > 0 {
		filter = append(filter, bson.E{Key: "position", Value: bson.D{{Key: "$lt", Value: window.before}}})
	}
	records, err := timelineRecords[T](ctx, collection, filter, order, limit+1)
	if err != nil {
		return nil, false, err
	}
	more := len(records) > limit
	if more {
		records = records[:limit]
	}
	if order < 0 {
		slices.Reverse(records)
	}
	if records == nil {
		records = []T{}
	}
	return records, more, nil
}

func timelineNodeFilter(filter bson.D, nodeID string) bson.D {
	if nodeID != "" {
		filter = append(filter, bson.E{Key: "timeline.node_id", Value: nodeID})
	}
	return filter
}

func timelineAdapterFilter(filter bson.D, adapter string) bson.D {
	const key = "timeline.adapter"
	adapter = strings.TrimSpace(adapter)
	switch adapter {
	case "", "all":
		return filter
	case "hooks":
		return append(filter, bson.E{Key: key, Value: bson.D{{Key: "$in", Value: bson.A{
			observability.AdapterHooks, observability.AdapterLegacyHooks,
		}}}})
	case "otel":
		return append(filter, bson.E{Key: key, Value: bson.D{{Key: "$in", Value: bson.A{
			observability.AdapterOTEL, observability.AdapterLegacyOTEL,
		}}}})
	case "live":
		return append(filter, bson.E{Key: key, Value: bson.D{{Key: "$nin", Value: bson.A{
			observability.AdapterHooks, observability.AdapterLegacyHooks, observability.AdapterOTEL, observability.AdapterLegacyOTEL,
		}}}})
	case "unknown":
		// The MySQL and PostgreSQL adapters coalesce an absent source adapter
		// to "unknown" for filtering. Keep the original payload undisturbed.
		return append(filter, bson.E{Key: key, Value: bson.D{{Key: "$in", Value: bson.A{"unknown", "", nil}}}})
	default:
		return append(filter, bson.E{Key: key, Value: adapter})
	}
}

func timelineRecords[T any](ctx context.Context, collection *mongo.Collection, filter bson.D, order, limit int) ([]T, error) {
	opts := options.Find().
		SetSort(bson.D{{Key: "position", Value: order}}).
		SetProjection(bson.D{{Key: "_id", Value: 0}, {Key: "payload", Value: 1}}).
		SetBatchSize(maxTimelinePageSize)
	if limit > 0 {
		opts.SetLimit(int64(limit))
	}
	rows, err := collection.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	var records []T
	for rows.Next(ctx) {
		var row struct {
			Payload []byte `bson:"payload"`
		}
		if err := rows.Decode(&row); err != nil {
			return nil, err
		}
		var record T
		if err := json.Unmarshal(row.Payload, &record); err != nil {
			return nil, fmt.Errorf("decode MongoDB timeline record: %w", err)
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

// RunStreamView reads one execution snapshot, including metadata, timestamps
// and a bounded tail. It never hydrates artifact bodies for the stream.
func (r *RunsRepo) RunStreamView(id string) (domain.Run, bool) {
	run, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.Run, error) {
		run, err := r.readRunWithSelectedEvents(ctx, id)
		if err != nil {
			return domain.Run{}, err
		}
		collection := r.db.Collection(runEntries)
		run.Logs, err = timelineRecords[domain.LogRecord](ctx, collection, runKindFilter(id, logEntry), -1, streamTimelineSize)
		if err != nil {
			return domain.Run{}, err
		}
		run.Telemetry, err = timelineRecords[domain.TelemetryEvent](ctx, collection, runKindFilter(id, telemetryEntry), -1, streamTimelineSize)
		if err != nil {
			return domain.Run{}, err
		}
		slices.Reverse(run.Logs)
		slices.Reverse(run.Telemetry)
		return run, nil
	})
	return run, err == nil
}

func (r *RunsRepo) readRunWithSelectedEvents(ctx context.Context, id string) (domain.Run, error) {
	run, err := r.readRun(ctx, id, streamView)
	if err != nil {
		return domain.Run{}, err
	}
	collection := r.db.Collection(runEntries)
	timingEvents, err := readRunTimingEventsByRun(ctx, collection, []string{id})
	if err != nil {
		return domain.Run{}, err
	}
	timing := domain.ComputeRunTiming(run, timingEvents[id], time.Now().UTC())
	run.Timing = &timing
	run.Events, err = streamRunEvents(ctx, collection, run)
	return run, err
}

// readRunTimingEventsByRun shares the caller's snapshot. Callers must first
// scope runIDs to the runs they can read. Bound the ID list, never the history.
func readRunTimingEventsByRun(ctx context.Context, collection *mongo.Collection, runIDs []string) (map[string][]domain.RunEvent, error) {
	out := make(map[string][]domain.RunEvent)
	ids := slices.Clone(runIDs)
	slices.Sort(ids)
	for batch := range slices.Chunk(slices.Compact(ids), projectReadBatchSize) {
		if err := readTimingBatch(ctx, collection, batch, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func readTimingBatch(ctx context.Context, collection *mongo.Collection, ids []string, out map[string][]domain.RunEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	filter := bson.D{
		{Key: "run_id", Value: bson.D{{Key: "$in", Value: ids}}},
		{Key: "kind", Value: eventEntry},
		{Key: "timeline.event_type", Value: bson.D{{Key: "$in", Value: domain.RunTimingEventTypes}}},
	}
	// Position is unique within a run and kind. Preserve it for the stable
	// timestamp sort in ComputeRunTiming, especially across equal-time retries.
	opts := options.Find().SetSort(bson.D{{Key: "run_id", Value: 1}, {Key: "position", Value: 1}}).
		SetBatchSize(maxTimelinePageSize).
		SetProjection(bson.D{
			{Key: "_id", Value: 0}, {Key: "run_id", Value: 1},
			{Key: "timeline.node_id", Value: 1}, {Key: "timeline.event_type", Value: 1},
			{Key: "timeline.event_ns", Value: 1},
		})
	rows, err := collection.Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var row struct {
			RunID    string        `bson:"run_id"`
			Timeline entryTimeline `bson:"timeline"`
		}
		if err := rows.Decode(&row); err != nil {
			return err
		}
		if row.Timeline.EventNS != nil {
			out[row.RunID] = append(out[row.RunID], domain.RunEvent{
				RunID: row.RunID, NodeID: row.Timeline.NodeID, Type: row.Timeline.EventType,
				Timestamp: time.Unix(0, *row.Timeline.EventNS).UTC(),
			})
		}
	}
	return rows.Err()
}

func streamRunEvents(ctx context.Context, collection *mongo.Collection, run domain.Run) ([]domain.RunEvent, error) {
	filter := runKindFilter(run.ID, eventEntry)
	if run.WorkflowSnapshot.CollaborationMode == "group" {
		events, err := timelineRecords[domain.RunEvent](ctx, collection, filter, -1, streamTimelineSize)
		slices.Reverse(events)
		return events, err
	}
	var events []domain.RunEvent
	if run.WorkflowSnapshot.AutoSelectSandbox {
		first, err := timelineRecords[domain.RunEvent](ctx, collection,
			append(filter, bson.E{Key: "timeline.event_type", Value: domain.RunEventSandboxSelected}), 1, 1)
		if err != nil {
			return nil, err
		}
		events = append(events, first...)
	}
	if run.FailedBeforeAutoAssignment() {
		last, err := timelineRecords[domain.RunEvent](ctx, collection,
			append(filter, bson.E{Key: "timeline.event_type", Value: domain.RunEventFailed}), -1, 1)
		if err != nil {
			return nil, err
		}
		events = append(events, last...)
	}
	return events, nil
}
