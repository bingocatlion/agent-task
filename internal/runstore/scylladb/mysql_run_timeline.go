// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/observability"

	"github.com/gocql/gocql"
)

func readMySQLRunTimelinePage[T any](ctx context.Context, repo *RunsRepo, timeline nativeRunTimeline, kind string,
	cursor int64, window nativeTimelineWindow, selectRow func(T) bool,
) ([]T, bool, error) {
	page := make([]T, 0, min(max(window.limit, 0), runTimelineMaxPage))
	lower, upper := int64(0), cursor
	order := "DESC"
	if window.afterSet {
		lower, order = max(window.after, 0), "ASC"
	} else if window.beforeSet && window.before > 0 {
		upper = min(window.before-1, upper)
	}
	if lower >= upper {
		return page, false, nil
	}
	query := "SELECT position,source_id,data,digest FROM " + repo.mySQLStageRows +
		" WHERE batch_id=? AND kind=? AND position>? AND position<=? ORDER BY position " + order
	partition := mySQLTimelineKind(timeline.historicalVersion, kind, timeline.run.ID)
	rows := repo.query(ctx, query, timeline.historicalBatch, partition, lower, upper).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	var pos int64
	var sourceID, digest string
	var data []byte
	var more bool
	for rows.Scan(&pos, &sourceID, &data, &digest) {
		var entry T
		if sourceID != timeline.run.ID || artifactDigest(data) != digest ||
			!validMySQLTimelinePayload(kind, timeline.run, pos, data) || json.Unmarshal(data, &entry) != nil {
			return nil, false, errors.Join(errMySQLRunImportInvalid, rows.Close())
		}
		if !selectRow(entry) {
			continue
		}
		if window.limit > 0 && len(page) == window.limit {
			more = true
			break
		}
		page = append(page, entry)
	}
	if err := rows.Close(); err != nil {
		return nil, false, err
	}
	if order == "DESC" {
		slices.Reverse(page)
	}
	return page, more, nil
}

func (r *ExecutionRunHTTPRepo) runLogPage(ctx context.Context, timeline nativeRunTimeline, nodeID string,
	window nativeTimelineWindow,
) ([]domain.LogRecord, bool, error) {
	if timeline.historicalBatch != (gocql.UUID{}) {
		return readMySQLRunTimelinePage(ctx, r.RunsRepo, timeline, "log", timeline.run.LogSequence, window,
			func(log domain.LogRecord) bool { return nodeID == "" || nodeID == log.Context.NodeID })
	}
	return readNativeTimelinePage(ctx, r.tasks, timeline, nodeID, window, nativeRunnerLog)
}

func (r *ExecutionRunHTTPRepo) runTelemetryPage(ctx context.Context, timeline nativeRunTimeline, nodeID, adapter string,
	window nativeTimelineWindow, predicate func(domain.TelemetryEvent) bool,
) ([]domain.TelemetryEvent, bool, error) {
	matches := func(event domain.TelemetryEvent) bool {
		return observability.MatchAdapter(event, adapter) && (predicate == nil || predicate(event))
	}
	if timeline.historicalBatch != (gocql.UUID{}) {
		return readMySQLRunTimelinePage(ctx, r.RunsRepo, timeline, "telemetry", timeline.run.TelemetrySequence, window,
			func(event domain.TelemetryEvent) bool {
				return (nodeID == "" || nodeID == event.NodeID || event.NodeID == "" && nodeID == event.Context.NodeID) && matches(event)
			})
	}
	return readNativeTimelinePage(ctx, r.tasks, timeline, nodeID, window, func(t nativeRunTimeline, event domain.RunnerTaskEvent) (domain.TelemetryEvent, bool) {
		observation, ok := nativeRunnerObservation(t, event)
		return observation, ok && matches(observation)
	})
}
