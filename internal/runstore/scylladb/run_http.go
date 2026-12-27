// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	runTimelinePageSize = 100
	runTimelineMaxPage  = 200
	runTimelineDumpSize = 20000
	runTimelineViewSize = 80
)

var (
	_ runstore.HTTPStore            = (*ExecutionRunHTTPRepo)(nil)
	_ runstore.FixedHTTPQueries     = (*ExecutionRunHTTPRepo)(nil)
	_ runstore.StreamPositionReader = (*ExecutionRunHTTPRepo)(nil)
)

// ExecutionRunHTTPRepo serves run headers, artifacts and the original native
// Runner event stream from the same audited execution catalog.
type ExecutionRunHTTPRepo struct {
	*RunsRepo
	*ArtifactsRepo
	tasks *RunnerTasksRepo
}

func OpenExecutionRunHTTPRepo(runs *RunsRepo, artifacts *ArtifactsRepo, tasks *RunnerTasksRepo) (*ExecutionRunHTTPRepo, error) {
	if runs == nil || artifacts == nil || artifacts.runs == nil || tasks == nil || tasks.nativeRuns == nil ||
		!runs.nativeScripts || artifacts.runs.session != runs.session || artifacts.runs.table != runs.table ||
		tasks.session != runs.session || tasks.nativeRuns.table != runs.table {
		return nil, errors.New("ScyllaDB run HTTP requires the runs, artifacts and Runner tasks from one catalog")
	}
	return &ExecutionRunHTTPRepo{RunsRepo: runs, ArtifactsRepo: artifacts, tasks: tasks}, nil
}

type nativeRunTimeline struct {
	run               domain.Run
	task, node        string
	cursor            int64
	attempt           int
	offset            int64
	spans             []nativeRunTimelineSpan
	historicalBatch   gocql.UUID
	historicalVersion int
}

type nativeRunTimelineSpan struct {
	taskID  string
	nodeID  string
	attempt int
	offset  int64
	cursor  int64
}

type nativeTimelineView uint8

const (
	nativeTimelineHeader nativeTimelineView = iota
	nativeTimelineGraph
	nativeTimelineDetail
)

func (r *ExecutionRunHTTPRepo) readNativeTimeline(ctx context.Context, id string, view nativeTimelineView) (nativeRunTimeline, error) {
	if r.familyHandoff && validFamilyChildID(id) {
		run, err := r.loadFamilyChild(ctx, id)
		if !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			return nativeRunTimeline{run: run}, err
		}
	}
	projection := "run_header"
	if view != nativeTimelineHeader {
		projection = "run_payload"
	}
	command, err := r.readPublicRunCommand(ctx, id, projection, true)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		run, err := r.loadRun(ctx, id)
		return nativeRunTimeline{run: run}, err
	}
	if err != nil {
		return nativeRunTimeline{}, err
	}
	run, err := command.visibleRun()
	if err != nil {
		return nativeRunTimeline{}, err
	}
	timeline := nativeRunTimeline{run: run}
	if command.mySQLOrigin != nil && r.mySQLStageRows != "" {
		timeline.historicalBatch = command.mySQLOrigin.BatchID
		timeline.historicalVersion = command.mySQLOrigin.Version
	}
	script := command.nativeScript
	if script == nil {
		return timeline, nil
	}
	for _, prior := range script.Prior {
		if err := r.appendNativeTimelineSpan(ctx, &timeline, prior, 1, view); err != nil {
			return nativeRunTimeline{}, err
		}
	}
	for index, prior := range script.Reworks {
		if err := r.appendNativeTimelineSpan(ctx, &timeline, prior.Script, index+1, view); err != nil {
			return nativeRunTimeline{}, err
		}
	}
	if err := r.appendNativeTimelineSpan(ctx, &timeline, *script, script.nodeAttempt(), view); err != nil {
		return nativeRunTimeline{}, err
	}
	timeline.run.LogSequence, timeline.run.TelemetrySequence = timeline.cursor, timeline.cursor
	return timeline, nil
}

func (r *ExecutionRunHTTPRepo) appendNativeTimelineSpan(ctx context.Context, timeline *nativeRunTimeline,
	script fixedNativeScriptEvidence, nodeAttempt int, view nativeTimelineView,
) error {
	// Details need the cursor, not the Runner partition. A completed
	// attempt carries the exact cursor sealed while its Worker held the
	// lease. Page readers still verify the source before reading events.
	if view == nativeTimelineDetail && script.Result != nil {
		return timeline.appendSpan(script.TaskID, script.NodeID, nodeAttempt, script.Result.EventCursor)
	}
	row, err := r.tasks.readTask(ctx, script.TaskID, false)
	if err != nil {
		return err
	}
	if row.version == 0 && script.Result == nil && script.StartedAttempt == 0 {
		return nil
	}
	if row.version == 0 || row.run != timeline.run.ID || row.node != script.NodeID || row.runner != script.RunnerID ||
		row.maxAttempts != fixedNativeScriptAttempt || row.attempt < script.StartedAttempt {
		return ErrFixedNativeScriptConflict
	}
	if result := script.Result; result != nil {
		if !row.terminal() || row.operation != result.TaskOperation || row.version != result.TaskVersion ||
			row.attempt != result.RunnerAttempt || row.eventCursor != result.EventCursor {
			return ErrFixedNativeScriptConflict
		}
	}
	return timeline.appendSpan(script.TaskID, script.NodeID, nodeAttempt, row.eventCursor)
}

func (timeline *nativeRunTimeline) appendSpan(taskID, nodeID string, nodeAttempt int, cursor int64) error {
	if cursor < 0 || cursor > math.MaxInt64-timeline.cursor {
		return ErrFixedNativeScriptConflict
	}
	timeline.spans = append(timeline.spans, nativeRunTimelineSpan{taskID: taskID, nodeID: nodeID,
		attempt: nodeAttempt, offset: timeline.cursor, cursor: cursor})
	timeline.cursor += cursor
	return nil
}

func (r *ExecutionRunHTTPRepo) RunExists(id string) bool {
	_, found, err := r.ReadRunStatus(context.Background(), id)
	return err == nil && found
}

func (r *ExecutionRunHTTPRepo) RunRevision(id string) (int, bool) {
	run, err := r.RunHeader(id)
	return run.Revision, err == nil && run.ID != ""
}

func (r *ExecutionRunHTTPRepo) ReadRunStreamPosition(ctx context.Context, runID string) (runstore.StreamPosition, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	timeline, err := r.readNativeTimeline(ctx, runID, nativeTimelineHeader)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || errors.Is(err, runstore.ErrRunDispatchDeleted) {
		return runstore.StreamPosition{}, false, nil
	}
	if err != nil {
		return runstore.StreamPosition{}, false, err
	}
	return runstore.StreamPosition{
		Revision: timeline.run.Revision, LogSequence: timeline.run.LogSequence,
		TelemetrySequence: timeline.run.TelemetrySequence,
	}, true, nil
}

func (r *ExecutionRunHTTPRepo) RunView(id string) (domain.Run, bool) {
	run, found, err := r.RunViewContext(context.Background(), id)
	return run, found && err == nil
}

func (r *ExecutionRunHTTPRepo) RunViewContext(ctx context.Context, id string) (domain.Run, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	timeline, err := r.readNativeTimeline(ctx, id, nativeTimelineDetail)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || errors.Is(err, runstore.ErrRunDispatchDeleted) {
		return domain.Run{}, false, nil
	}
	if err != nil {
		return domain.Run{}, false, err
	}
	return nativeRunView(timeline.run), true, nil
}

func (r *ExecutionRunHTTPRepo) RunStreamView(id string) (domain.Run, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	timeline, err := r.readNativeTimeline(ctx, id, nativeTimelineGraph)
	if err != nil {
		return domain.Run{}, false
	}
	run := nativeRunView(timeline.run)
	window := nativeTimelineWindow{limit: runTimelineViewSize}
	run.Logs, _, err = r.runLogPage(ctx, timeline, "", window)
	if err != nil {
		return domain.Run{}, false
	}
	run.Telemetry, _, err = r.runTelemetryPage(ctx, timeline, "", "", window, nil)
	return run, err == nil
}

func nativeRunView(run domain.Run) domain.Run {
	run.ArtifactCount = max(run.ArtifactCount, len(run.Artifacts))
	timing := domain.ComputeRunTiming(run, run.Events, time.Now().UTC())
	run.Timing = &timing
	run.Events = runViewEvents(run)
	return run
}

type nativeTimelineWindow struct {
	after, before       int64
	afterSet, beforeSet bool
	limit               int
}

func nativeTimelinePageLimit(limit int) int {
	if limit <= 0 {
		limit = runTimelinePageSize
	}
	return min(limit, runTimelineMaxPage)
}

func readNativeTimelinePage[T any](ctx context.Context, tasks *RunnerTasksRepo, timeline nativeRunTimeline, nodeID string,
	window nativeTimelineWindow, convert func(nativeRunTimeline, domain.RunnerTaskEvent) (T, bool),
) ([]T, bool, error) {
	page := make([]T, 0, min(max(window.limit, 0), runTimelineMaxPage))
	if timeline.cursor == 0 {
		return page, false, nil
	}
	lower, upper := int64(0), timeline.cursor
	order := "DESC"
	if window.afterSet {
		lower, order = max(window.after, 0), "ASC"
	} else if window.beforeSet && window.before > 0 {
		upper = min(window.before-1, upper)
	}
	if lower >= upper {
		return page, false, nil
	}
	spans := timeline.spans
	if order == "DESC" {
		spans = slices.Clone(spans)
		slices.Reverse(spans)
	}
	more := false
	for _, span := range spans {
		localLower, localUpper := max(0, lower-span.offset), min(span.cursor, upper-span.offset)
		if localLower >= localUpper || nodeID != "" && nodeID != span.nodeID {
			continue
		}
		timeline.task, timeline.node, timeline.offset, timeline.attempt = span.taskID, span.nodeID, span.offset, span.attempt
		query := "SELECT cursor,event_payload FROM " + tasks.authority +
			" WHERE task_id = ? AND cursor > ? AND cursor <= ? ORDER BY cursor " + order
		rows := tasks.query(ctx, query, span.taskID, localLower, localUpper).
			Consistency(gocql.LocalQuorum).PageSize(64).Iter()
		var cursor int64
		var payload []byte
		for rows.Scan(&cursor, &payload) {
			var event domain.RunnerTaskEvent
			if json.Unmarshal(payload, &event) != nil || cursor != event.Seq {
				_ = rows.Close()
				return nil, false, ErrFixedNativeScriptConflict
			}
			record, ok := convert(timeline, event)
			if !ok {
				continue
			}
			if window.limit > 0 && len(page) == window.limit {
				more = true
				break
			}
			page = append(page, record)
		}
		if err := rows.Close(); err != nil {
			return nil, false, err
		}
		if more {
			break
		}
	}
	if order == "DESC" {
		slices.Reverse(page)
	}
	return page, more, nil
}

func (timeline nativeRunTimeline) context() domain.TelemetryContext {
	scope := timeline.run.ExecutionContext
	scope.RunID, scope.NodeID, scope.Attempt = timeline.run.ID, timeline.node, max(fixedNativeScriptAttempt, timeline.attempt)
	return scope
}

func timelineEventID(taskID string, sequence int64) string {
	return taskID + "/" + strconv.FormatInt(sequence, 10)
}

func nativeRunnerLog(timeline nativeRunTimeline, event domain.RunnerTaskEvent) (domain.LogRecord, bool) {
	level, stream := "info", event.Type
	switch event.Type {
	case "stdout":
	case "stderr":
		level = "error"
	case "system":
		stream = "worker"
	default:
		return domain.LogRecord{}, false
	}
	return domain.LogRecord{SpecVersion: domain.ObservabilitySpecVersion, ID: timelineEventID(timeline.task, event.Seq),
		Sequence: timeline.offset + event.Seq, Timestamp: event.Ts, Level: level, Stream: stream, Body: event.Data,
		Source: domain.TelemetrySource{Layer: "executor", Adapter: "runner-v1", Provider: "terminal"}, Context: timeline.context()}, true
}

func nativeRunnerObservation(timeline nativeRunTimeline, event domain.RunnerTaskEvent) (domain.TelemetryEvent, bool) {
	var observation domain.TelemetryEvent
	if event.Type != "observation" || json.Unmarshal([]byte(event.Data), &observation) != nil {
		return observation, false
	}
	observation.ID, observation.Sequence = timelineEventID(timeline.task, event.Seq), timeline.offset+event.Seq
	observation.SpecVersion, observation.Timestamp = domain.ObservabilitySpecVersion, event.Ts
	observation.RunID, observation.NodeID, observation.Context = timeline.run.ID, timeline.node, timeline.context()
	if observation.Source.Layer == "" {
		observation.Source.Layer = "executor"
	}
	if observation.Source.Adapter == "" {
		observation.Source.Adapter = "runner-v1"
	}
	if observation.Source.Provider == "" {
		observation.Source.Provider = "terminal"
	}
	if observation.Provider == "" {
		observation.Provider = "terminal"
	}
	return observation, true
}

func (r *ExecutionRunHTTPRepo) QueryRunLogs(runID, nodeID string, after, before int64, afterSet, beforeSet bool, limit int) (runstore.LogPage, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	timeline, err := r.readNativeTimeline(ctx, runID, nativeTimelineHeader)
	if err != nil {
		return runstore.LogPage{}, err
	}
	window := nativeTimelineWindow{after: after, before: before, afterSet: afterSet, beforeSet: beforeSet, limit: nativeTimelinePageLimit(limit)}
	logs, more, err := r.runLogPage(ctx, timeline, nodeID, window)
	page := runstore.LogPage{Logs: logs, Sequence: timeline.run.LogSequence, HasMore: more}
	if len(logs) > 0 {
		page.NextBefore, page.NextAfter = logs[0].Sequence, logs[len(logs)-1].Sequence
	}
	return page, err
}

func (r *ExecutionRunHTTPRepo) QueryRunTelemetry(runID, nodeID, adapter string, after, before int64, afterSet, beforeSet bool, limit int) (runstore.TelemetryPage, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	timeline, err := r.readNativeTimeline(ctx, runID, nativeTimelineHeader)
	if err != nil {
		return runstore.TelemetryPage{}, err
	}
	window := nativeTimelineWindow{after: after, before: before, afterSet: afterSet, beforeSet: beforeSet, limit: nativeTimelinePageLimit(limit)}
	events, more, err := r.runTelemetryPage(ctx, timeline, nodeID, adapter, window, nil)
	page := runstore.TelemetryPage{Events: events, Sequence: timeline.run.TelemetrySequence, HasMore: more}
	if len(events) > 0 {
		page.NextBefore, page.NextAfter = events[0].Sequence, events[len(events)-1].Sequence
	}
	return page, err
}

func (r *ExecutionRunHTTPRepo) DumpRunLogs(runID, nodeID string) ([]domain.LogRecord, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	timeline, err := r.readNativeTimeline(ctx, runID, nativeTimelineHeader)
	if err != nil {
		return nil, err
	}
	logs, _, err := r.runLogPage(ctx, timeline, nodeID, nativeTimelineWindow{afterSet: true, limit: runTimelineDumpSize})
	return logs, err
}

func (r *ExecutionRunHTTPRepo) TelemetryEventExists(runID, eventID string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	timeline, err := r.readNativeTimeline(ctx, runID, nativeTimelineHeader)
	if err != nil {
		return false
	}
	if timeline.historicalBatch != (gocql.UUID{}) {
		events, _, err := r.runTelemetryPage(ctx, timeline, "", "", nativeTimelineWindow{afterSet: true, limit: 1},
			func(event domain.TelemetryEvent) bool { return event.ID == eventID })
		return err == nil && len(events) == 1
	}
	taskID, raw, match := strings.Cut(eventID, "/")
	sequence, err := strconv.ParseInt(raw, 10, 64)
	if !match || err != nil || sequence <= 0 || timelineEventID(taskID, sequence) != eventID {
		return false
	}
	index := slices.IndexFunc(timeline.spans, func(span nativeRunTimelineSpan) bool { return span.taskID == taskID })
	if index < 0 || sequence > timeline.spans[index].cursor {
		return false
	}
	span := timeline.spans[index]
	timeline.task, timeline.node, timeline.offset, timeline.attempt = span.taskID, span.nodeID, span.offset, span.attempt
	var payload []byte
	query := "SELECT event_payload FROM " + r.tasks.authority + " WHERE task_id = ? AND cursor = ?"
	if err := r.tasks.query(ctx, query, taskID, sequence).Consistency(gocql.LocalQuorum).Scan(&payload); err != nil {
		return false
	}
	var event domain.RunnerTaskEvent
	if json.Unmarshal(payload, &event) != nil || event.Seq != sequence {
		return false
	}
	_, ok := nativeRunnerObservation(timeline, event)
	return ok
}

func (r *ExecutionRunHTTPRepo) SOPDetectionTools(runID string, limit int) ([]domain.TelemetryEvent, error) {
	if limit == 0 {
		return []domain.TelemetryEvent{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	timeline, err := r.readNativeTimeline(ctx, runID, nativeTimelineHeader)
	if err != nil {
		return nil, err
	}
	events, _, err := r.runTelemetryPage(ctx, timeline, "", "", nativeTimelineWindow{limit: limit},
		func(event domain.TelemetryEvent) bool { return event.Category == "tool" })
	slices.Reverse(events)
	return events, err
}
