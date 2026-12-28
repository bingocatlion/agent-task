// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"fmt"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

var errCutoverRunnerHistory = errors.New("ScyllaDB cutover archive cannot prove the exact terminal Runner task history")

func readCutoverRunnerTask(id string, partition []ScyllaMySQLReverseNativeRow) (scyllaTaskRow, []domain.RunnerTaskEvent, error) {
	var authority scyllaTaskRow
	var events []domain.RunnerTaskEvent
	var firstMarker, latest int64
	markers := 0
	seen := make(map[int64]bool, len(partition))
	for _, row := range partition {
		if len(row.Columns) < 2 || len(row.Columns) != len(row.Cells) || len(row.cell("cursor")) != 8 || row.text("task_id") != id {
			return scyllaTaskRow{}, nil, errCutoverRunnerHistory
		}
		cursor := row.number("cursor")
		if seen[cursor] {
			return scyllaTaskRow{}, nil, errCutoverRunnerHistory
		}
		seen[cursor] = true
		switch {
		case cursor == 0:
			if len(row.cell("operation_id")) != 16 || row.number("lease_until_ms") != 0 {
				return scyllaTaskRow{}, nil, errCutoverRunnerHistory
			}
			var err error
			authority, err = readScyllaReconciliationTask(row)
			if err != nil {
				return scyllaTaskRow{}, nil, err
			}
		case cursor < 0:
			if slices.ContainsFunc(row.Cells[2:], func(value []byte) bool { return value != nil }) {
				return scyllaTaskRow{}, nil, errCutoverRunnerHistory
			}
			firstMarker = min(firstMarker, cursor)
			markers++
		default:
			for i, column := range row.Columns[2:] {
				if column != `"event_payload"` && row.Cells[i+2] != nil {
					return scyllaTaskRow{}, nil, errCutoverRunnerHistory
				}
			}
			event, err := decodeScyllaReverseTaskEvent(cursor, row.cell("event_payload"))
			if err != nil {
				return scyllaTaskRow{}, nil, err
			}
			events = append(events, event)
			latest = max(latest, cursor)
		}
	}
	if authority.id == "" || latest != authority.eventCursor || len(events) != markers ||
		firstMarker < -int64(authority.attempt)*domain.RunnerEventSequenceLimit {
		return scyllaTaskRow{}, nil, errCutoverRunnerHistory
	}
	return authority, events, nil
}

func projectCutoverRunnerRows(task domain.RunnerTask, events []domain.RunnerTaskEvent) ([]executionstorage.MySQLReverseStageRow, error) {
	taskRow, err := repo.ProjectScyllaMySQLTerminalTask(task)
	if err != nil {
		return nil, err
	}
	rows := make([]executionstorage.MySQLReverseStageRow, 0, len(events)+1)
	rows = append(rows, taskRow)
	for _, event := range events {
		row, err := repo.ProjectScyllaMySQLRunnerEvent(task.ID, event)
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (codec *scyllaReverseCodec) projectCutoverOrdinaryRunnerHistory(commands map[string]ScyllaMySQLReverseNativeRow,
	native map[string][]ScyllaMySQLReverseNativeRow, proof *MySQLScyllaCutoverOrdinaryProjectionReceipt,
) ([]executionstorage.MySQLReverseStageRow, error) {
	tickets := make(map[string]FixedAdmissionTicket)
	for _, row := range native[fixedAdmissionQueueTable] {
		id := row.text("run_id")
		if row.number("kind") != fixedAdmissionTicketKind || commands[id].Cells == nil {
			continue
		}
		ticket, err := decodeFixedAdmissionTicket(row.cell("receipt"), row.text("runner_id"), id, row.number("version"))
		if err != nil || !verifyRunTicket(ticket, FixedAdmissionReleased) || tickets[id].RunID != "" {
			return nil, errCutoverRunnerHistory
		}
		tickets[id] = ticket
	}
	partitions := make(map[string][]ScyllaMySQLReverseNativeRow)
	for _, row := range native[taskAuthorityTable] {
		id := row.text("task_id")
		partitions[id] = append(partitions[id], row)
	}
	seen := make(map[string]bool)
	converted := make(map[string]bool)
	deferred := make(map[string]bool)
	var projected []executionstorage.MySQLReverseStageRow
	for id, row := range commands {
		raw := row.cell("native_script")
		if len(raw) == 0 {
			if isCutoverNativeDeleted(row) && len(row.cell("native_checkpoint")) != 0 {
				deferred[id] = true
			}
			continue
		}
		script, err := readFixedNativeScriptEvidence(raw)
		if err != nil {
			return nil, err
		}
		// The v46 family archive omits native Issue anchors and retained
		// checkpoint chunks. Their original Runner history needs that evidence.
		if issueRunKeyPattern.MatchString(row.text("dispatch_key")) || len(row.cell("native_checkpoint")) != 0 || script.lastReworkCheckpoint() != nil {
			deferred[id] = true
			continue
		}
		state := commandActive
		if isCutoverNativeDeleted(row) {
			state = commandDeleted
		}
		item, err := readScyllaReconciliationRunState(row.text("project_id"), row, nil, reverseCheckpointInventory{}, state)
		if err != nil {
			return nil, fmt.Errorf("settled ordinary Run evidence: %w", err)
		}
		rows, err := codec.projectCutoverOrdinaryRunTasks(item, tickets[id], partitions, seen, state == commandActive)
		if err != nil {
			return nil, err
		}
		projected = append(projected, rows...)
		converted[id] = true
	}
	for _, row := range native[taskAuthorityTable] {
		if row.number("cursor") != 0 || seen[row.text("task_id")] {
			continue
		}
		runID := row.text("run_id")
		if converted[runID] {
			return nil, fmt.Errorf("%w: detached task for a converted Run", errCutoverRunnerHistory)
		}
		if command := commands[runID]; isCutoverNativeDeleted(command) {
			deferred[runID] = true
		}
	}
	proof.RunnerDeferredRuns = len(deferred)
	return projected, nil
}

func (codec *scyllaReverseCodec) projectCutoverOrdinaryRunTasks(item scyllaReconciliationRun, ticket FixedAdmissionTicket,
	partitions map[string][]ScyllaMySQLReverseNativeRow, seen map[string]bool, retainTimeline bool,
) ([]executionstorage.MySQLReverseStageRow, error) {
	var projected []executionstorage.MySQLReverseStageRow
	if item.neverLeased != nil {
		if *item.neverLeased != ticket || len(item.spans) != 1 || item.cleanup.Receipt != nil {
			return nil, errCutoverRunnerHistory
		}
	} else {
		if !item.cleanup.authorizesReleased(ticket) || seen[item.cleanup.TaskID] {
			return nil, errCutoverRunnerHistory
		}
		cleanup, events, err := readCutoverRunnerTask(item.cleanup.TaskID, partitions[item.cleanup.TaskID])
		if err != nil {
			return nil, err
		}
		receipt, err := cleanup.workspaceCleanupReceipt(item.cleanup.runnerTask())
		receipt.ReleaseOperation = nativeCleanupReleaseOperation(item.cleanup, receipt.TaskOperation)
		if err != nil || receipt != *item.cleanup.Receipt {
			return nil, errCutoverRunnerHistory
		}
		task, err := cleanup.task()
		if err != nil {
			return nil, err
		}
		projected, err = projectCutoverRunnerRows(task, events)
		if err != nil {
			return nil, err
		}
		seen[cleanup.id] = true
	}
	for _, span := range item.spans {
		state, events, err := readCutoverRunnerTask(span.taskID, partitions[span.taskID])
		if err != nil {
			return nil, err
		}
		if seen[state.id] || state.run != item.run.ID || state.runner != item.script.RunnerID || !span.matchesTask(state) {
			return nil, errCutoverRunnerHistory
		}
		task, err := state.task()
		if err != nil {
			return nil, err
		}
		if item.neverLeased != nil {
			if !state.neverLeasedCancellation() || state.created != span.script.PreparedMS {
				return nil, errCutoverRunnerHistory
			}
		} else if state.attempt < 1 {
			return nil, errCutoverRunnerHistory
		} else if err := span.checkContinuedTask(item.run, state, task, item.script, item.cleanup.WorkspaceIdentity); err != nil {
			return nil, err
		}
		if retainTimeline {
			for _, event := range events {
				if err := codec.addRunnerTimelineEvent(runCommand{run: item.run}, state, span, event); err != nil {
					return nil, err
				}
			}
		}
		rows, err := projectCutoverRunnerRows(task, events)
		if err != nil {
			return nil, err
		}
		seen[state.id] = true
		projected = append(projected, rows...)
	}
	return projected, nil
}
