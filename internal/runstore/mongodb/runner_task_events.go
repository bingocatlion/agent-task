// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type runnerTaskEventID struct {
	TaskID   string `bson:"task_id"`
	Attempt  int    `bson:"attempt"`
	LocalSeq int64  `bson:"local_seq"`
}

type runnerTaskEventDoc struct {
	ID        runnerTaskEventID `bson:"_id"`
	Seq       int64             `bson:"seq"`
	Type      string            `bson:"type"`
	Data      string            `bson:"data"`
	Timestamp *int64            `bson:"timestamp_ns,omitempty"`
}

func (r *RunnersRepo) AppendLeasedRunnerTaskEvents(id, runnerID string, attempt int, now time.Time, events []domain.RunnerTaskEvent) (int, error) {
	return withRunnerTaskLease(r, id, runnerID, attempt, now, func(ctx context.Context, doc runnerTaskDoc, _ *runnerTaskPayloadWrite) (int, error) {
		if len(events) == 0 {
			return 0, nil
		}
		return r.appendRunnerEvents(ctx, doc, events)
	})
}

func (r *RunnersRepo) appendRunnerEvents(ctx context.Context, doc runnerTaskDoc, events []domain.RunnerTaskEvent) (int, error) {
	ordered := slices.Clone(events)
	slices.SortStableFunc(ordered, func(a, b domain.RunnerTaskEvent) int { return cmp.Compare(a.Seq, b.Seq) })
	ids := make([]runnerTaskEventID, 0, len(ordered))
	batch := make([]domain.RunnerTaskEvent, 0, len(ordered))
	for _, event := range ordered {
		if event.Seq <= 0 || event.Seq >= domain.RunnerEventSequenceLimit {
			return 0, errors.New("invalid runner task event sequence")
		}
		if len(batch) > 0 && batch[len(batch)-1].Seq == event.Seq {
			continue
		}
		ids = append(ids, runnerTaskEventID{TaskID: doc.ID, Attempt: doc.Attempt, LocalSeq: event.Seq})
		batch = append(batch, event)
	}
	collection := r.db.Collection(runnerTaskEvents)
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
	rows, err := collection.Find(ctx, filter, options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return 0, err
	}
	var previous []runnerTaskEventDoc
	if err := rows.All(ctx, &previous); err != nil {
		return 0, err
	}
	seen := make(map[runnerTaskEventID]bool, len(previous))
	for _, row := range previous {
		seen[row.ID] = true
	}

	base := (int64(doc.Attempt) - 1) * domain.RunnerEventSequenceLimit
	cursor := doc.EventCursor
	pending := make([]runnerTaskEventDoc, 0, len(batch)-len(previous))
	for i, event := range batch {
		id := ids[i]
		if seen[id] {
			continue
		}
		if cursor == math.MaxInt64 {
			return 0, errors.New("runner task event cursor is exhausted")
		}
		// Normal batches keep the relational store's attempt offset. A
		// delayed lower sequence is assigned beyond the published cursor so
		// consumers that have already paged ahead can still read it.
		cursor = max(cursor+1, base+event.Seq)
		pending = append(pending, runnerTaskEventDoc{
			ID: id, Seq: cursor, Type: event.Type, Data: event.Data, Timestamp: timeToUnixNS(&event.Ts),
		})
	}
	if len(pending) == 0 {
		return 0, nil
	}
	if _, err := collection.InsertMany(ctx, pending); err != nil {
		return 0, err
	}
	if err := r.updateRunnerTask(ctx, doc.ID, bson.D{{Key: "event_cursor", Value: cursor}}); err != nil {
		return 0, err
	}
	return len(pending), nil
}

func (r *RunnersRepo) RunnerTaskEvents(taskID string) []domain.RunnerTaskEvent {
	return r.RunnerTaskEventsAfter(taskID, 0)
}

func (r *RunnersRepo) RunnerTaskEventsAfter(taskID string, after int64) []domain.RunnerTaskEvent {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{
		{Key: "_id.task_id", Value: taskID},
		{Key: "seq", Value: bson.D{{Key: "$gt", Value: after}}},
	}
	opts := options.Find().SetSort(bson.D{{Key: "seq", Value: 1}})
	rows, err := r.db.Collection(runnerTaskEvents).Find(ctx, filter, opts)
	if err != nil {
		return []domain.RunnerTaskEvent{}
	}
	defer rows.Close(ctx)
	out := []domain.RunnerTaskEvent{}
	for rows.Next(ctx) {
		var row runnerTaskEventDoc
		if err := rows.Decode(&row); err != nil {
			return []domain.RunnerTaskEvent{}
		}
		event := domain.RunnerTaskEvent{Seq: row.Seq, Type: row.Type, Data: row.Data}
		if timestamp := timeFromUnixNS(row.Timestamp); timestamp != nil {
			event.Ts = *timestamp
		}
		out = append(out, event)
	}
	if rows.Err() != nil {
		return []domain.RunnerTaskEvent{}
	}
	return out
}
