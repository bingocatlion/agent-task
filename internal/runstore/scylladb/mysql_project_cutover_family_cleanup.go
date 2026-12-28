// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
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
	expected := cleanup.task()
	authority, events, err := readCutoverRunnerTask(expected.ID, partition)
	if err != nil || cleanup.Receipt == nil {
		return nil, errors.Join(errCutoverFamilyCleanup, err)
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
	return projectCutoverRunnerRows(task, events)
}
