// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
)

var errCutoverFamilyCleanup = errors.New("ScyllaDB family archive cannot prove the exact terminal Runner cleanup history")

func projectCutoverFamilyCleanup(runs map[string]domain.Run, roots map[string]bool,
	familyRows, authorityRows []ScyllaMySQLReverseNativeRow,
) ([]executionstorage.MySQLReverseStageRow, error) {
	slots := make(map[string]FixedAdmissionTicket, len(roots))
	for _, row := range familyRows {
		if row.number("kind") != runFamilyHandoffKind || row.text("entry_id") != runFamilySourceKey {
			continue
		}
		root := row.text("root_id")
		body := row.cell("payload")
		var source runFamilyHandoffRecord
		if !roots[root] || slots[root].RunID != "" || len(body) > runFamilyHandoffLimit || json.Unmarshal(body, &source) != nil ||
			!source.valid() || source.Handle.RunID != root || source.Slot.RunnerID != runs[root].ExecutionContext.ExecutionRunnerID {
			return nil, errCutoverFamilyCleanup
		}
		slots[root] = source.Slot
	}
	cleanups := make(map[string]runFamilyCleanup)
	settled := make(map[string]bool, len(roots))
	for _, row := range familyRows {
		if row.number("kind") != runFamilyCleanupKind || row.text("entry_id") != runFamilyCleanupKey {
			continue
		}
		root := row.text("root_id")
		run, slot := runs[root], slots[root]
		if !roots[root] || settled[root] || slot.RunID != root || run.ID != root {
			return nil, errCutoverFamilyCleanup
		}
		head := runFamilyHead{lease: runstore.Lease{Generation: run.Generation}}
		cleanup, err := decodeFamilyCleanup(head, run, slot, row.cell("payload"))
		if err != nil || cleanup.Released == nil {
			return nil, errCutoverFamilyCleanup
		}
		settled[root] = true
		if cleanup.Receipt != nil {
			id := cleanup.task().ID
			if _, duplicate := cleanups[id]; duplicate {
				return nil, errCutoverFamilyCleanup
			}
			cleanups[id] = *cleanup
		}
	}
	if len(settled) != len(roots) {
		return nil, errCutoverFamilyCleanup
	}
	partitions := make(map[string][]ScyllaMySQLReverseNativeRow, len(cleanups))
	for _, row := range authorityRows {
		id := row.text("task_id")
		if _, required := cleanups[id]; required {
			partitions[id] = append(partitions[id], row)
		}
	}
	var projected []executionstorage.MySQLReverseStageRow
	for id, cleanup := range cleanups {
		rows, err := projectCutoverFamilyCleanupTask(cleanup, partitions[id])
		if err != nil {
			return nil, err
		}
		projected = append(projected, rows...)
	}
	return projected, nil
}

func projectCutoverFamilyCleanupTask(cleanup runFamilyCleanup, partition []ScyllaMySQLReverseNativeRow) ([]executionstorage.MySQLReverseStageRow, error) {
	var authority scyllaTaskRow
	for _, row := range partition {
		if row.number("cursor") != 0 {
			continue
		}
		if authority.id != "" || len(row.cell("operation_id")) != 16 || row.number("lease_until_ms") > 0 {
			return nil, errCutoverFamilyCleanup
		}
		var err error
		authority, err = readScyllaReconciliationTask(row)
		if err != nil {
			return nil, err
		}
	}
	expected := cleanup.task()
	if cleanup.Receipt == nil || authority.id != expected.ID {
		return nil, errCutoverFamilyCleanup
	}
	receipt, err := authority.workspaceCleanupReceipt(expected)
	if err != nil {
		return nil, errCutoverFamilyCleanup
	}
	receipt.ReleaseOperation = cleanup.releaseOperation()
	if receipt != *cleanup.Receipt {
		return nil, errCutoverFamilyCleanup
	}
	task, err := authority.task()
	if err != nil {
		return nil, err
	}
	taskRow, err := repo.ProjectScyllaMySQLTerminalTask(task)
	if err != nil {
		return nil, err
	}
	rows := []executionstorage.MySQLReverseStageRow{taskRow}
	var latest int64
	markers := 0
	for _, row := range partition {
		if raw := row.cell("cursor"); len(raw) != 8 || row.text("task_id") != expected.ID {
			return nil, errCutoverFamilyCleanup
		}
		cursor := row.number("cursor")
		if cursor == 0 {
			continue
		}
		if cursor < 0 {
			if cursor < -int64(authority.attempt)*domain.RunnerEventSequenceLimit || slices.ContainsFunc(row.Cells[2:], func(value []byte) bool { return value != nil }) {
				return nil, errCutoverFamilyCleanup
			}
			markers++
			continue
		}
		for i, column := range row.Columns[2:] {
			if column != `"event_payload"` && row.Cells[i+2] != nil {
				return nil, errCutoverFamilyCleanup
			}
		}
		var event domain.RunnerTaskEvent
		if cursor > authority.eventCursor || json.Unmarshal(row.cell("event_payload"), &event) != nil || event.Seq != cursor {
			return nil, errCutoverFamilyCleanup
		}
		projected, err := repo.ProjectScyllaMySQLRunnerEvent(task.ID, event)
		if err != nil {
			return nil, err
		}
		rows = append(rows, projected)
		latest = max(latest, cursor)
	}
	if latest != authority.eventCursor || len(rows) != markers+1 {
		return nil, errCutoverFamilyCleanup
	}
	return rows, nil
}
