// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

func (r *RunnerTasksRepo) AppendLeasedRunnerTaskEvents(id, runnerID string, attempt int, _ time.Time, events []domain.RunnerTaskEvent) (int, error) {
	if len(events) > 500 {
		return 0, ErrRunnerTaskUnsupported
	}
	ordered := slices.Clone(events)
	for _, event := range ordered {
		if event.Seq <= 0 || event.Seq >= domain.RunnerEventSequenceLimit || len(event.Type) > 64 || len(event.Data) > 64<<10 {
			return 0, ErrRunnerTaskUnsupported
		}
	}
	slices.SortStableFunc(ordered, func(a, b domain.RunnerTaskEvent) int { return cmp.Compare(a.Seq, b.Seq) })
	ordered = slices.CompactFunc(ordered, func(a, b domain.RunnerTaskEvent) bool { return a.Seq == b.Seq })
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	if len(ordered) == 0 {
		return r.appendTaskEventBatch(ctx, id, runnerID, attempt, nil)
	}
	accepted := 0
	// A header CAS and two rows per event share one partition and at most
	// nine statements, even when an HTTP request reports many events.
	for batch := range slices.Chunk(ordered, 4) {
		added, err := r.appendTaskEventBatch(ctx, id, runnerID, attempt, batch)
		accepted += added
		if err != nil {
			return accepted, err
		}
	}
	return accepted, nil
}

func (r *RunnerTasksRepo) appendTaskEventBatch(ctx context.Context, id, runnerID string, attempt int, events []domain.RunnerTaskEvent) (int, error) {
	for range taskMutationLimit {
		row, err := r.readTask(ctx, id, false)
		if err != nil {
			return 0, err
		}
		if !row.hasLease(runnerID, attempt) {
			return 0, runnertaskstore.ErrLeaseLost
		}
		if len(events) == 0 {
			return 0, nil
		}
		base := (int64(attempt) - 1) * domain.RunnerEventSequenceLimit
		keys := make([]int64, 0, len(events))
		for _, event := range events {
			keys = append(keys, -(base + event.Seq))
		}
		iter := r.query(ctx, `SELECT cursor FROM `+r.authority+` WHERE task_id = ? AND cursor IN ?`, id, keys).
			Consistency(gocql.LocalSerial).Iter()
		seen := make(map[int64]bool, len(keys))
		var key int64
		for iter.Scan(&key) {
			seen[key] = true
		}
		if err := iter.Close(); err != nil {
			return 0, err
		}
		batch := r.session.BatchWithContext(ctx, gocql.LoggedBatch).SerialConsistency(gocql.LocalSerial).
			DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
		batch.SetConsistency(gocql.LocalQuorum)
		cursor := row.eventCursor
		added := 0
		for i, event := range events {
			if seen[keys[i]] {
				continue
			}
			if cursor == math.MaxInt64 {
				return 0, ErrRunnerTaskUnsupported
			}
			cursor = max(cursor+1, base+event.Seq)
			event.Seq = cursor
			body, err := json.Marshal(event)
			if err != nil {
				return 0, err
			}
			batch.Query(`INSERT INTO `+r.authority+` (task_id,cursor,event_payload) VALUES (?,?,?)`, id, cursor, body)
			batch.Query(`INSERT INTO `+r.authority+` (task_id,cursor) VALUES (?,?)`, id, keys[i])
			added++
		}
		if added == 0 {
			return 0, nil
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return 0, err
		}
		batch.Query(`UPDATE `+r.authority+` SET event_cursor = ?, task_version = ?, operation_id = ? WHERE task_id = ? AND cursor = 0
			IF task_version = ? AND lease_until_ms > toUnixTimestamp(now())`, cursor, row.version+1, op, id, row.version)
		applied, result, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
		if result != nil {
			err = errors.Join(err, result.Close())
		}
		confirmed, err := r.confirmTaskCAS(ctx, id, row.version+1, op, applied, err)
		if err != nil {
			return 0, err
		}
		if confirmed {
			return added, nil
		}
	}
	return 0, runnertaskstore.ErrLeaseLost
}

func (r *RunnerTasksRepo) RunnerTaskEvents(id string) []domain.RunnerTaskEvent {
	return r.RunnerTaskEventsAfter(id, 0)
}

func (r *RunnerTasksRepo) RunnerTaskEventsAfter(id string, after int64) []domain.RunnerTaskEvent {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	iter := r.query(ctx, `SELECT cursor,event_payload FROM `+r.authority+` WHERE task_id = ? AND cursor > ?`, id, max(after, 0)).
		Consistency(gocql.LocalSerial).PageSize(128).Iter()
	var events []domain.RunnerTaskEvent
	var cursor int64
	var payload []byte
	for iter.Scan(&cursor, &payload) {
		var event domain.RunnerTaskEvent
		if json.Unmarshal(payload, &event) != nil || event.Seq != cursor {
			_ = iter.Close()
			return nil
		}
		events = append(events, event)
	}
	if iter.Close() != nil {
		return nil
	}
	return events
}
