// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"maps"
	"slices"
)

type scyllaRuntimeRestoreHistoricalRow struct {
	key, sourceDigest string
	data              []byte
}

func scyllaRuntimeRestoreHistoricalTable(table string) bool {
	switch table {
	case "runners", "runner_tasks", "runner_task_events", "run_asset_pins", scyllaRuntimeRestoreCheckpointHead, scyllaRuntimeRestoreCheckpointChunk:
		return true
	default:
		return false
	}
}

func (i *scyllaRuntimeRestoreNativeInventory) addHistorical(intent MySQLScyllaProjectMigration,
	history map[string][]scyllaRuntimeRestoreHistoricalRow,
) (string, map[string]int, error) {
	if len(history) == 0 {
		return "", nil, nil
	}
	batch := intent.batchUUID()
	manifest := make(map[string][][3]string, len(history))
	counts := make(map[string]int, len(history))
	for _, table := range slices.Sorted(maps.Keys(history)) {
		if !scyllaRuntimeRestoreHistoricalTable(table) {
			return "", nil, errScyllaRuntimeRestorePlan
		}
		rows := slices.Clone(history[table])
		slices.SortFunc(rows, func(a, b scyllaRuntimeRestoreHistoricalRow) int { return cmp.Compare(a.key, b.key) })
		for position, row := range rows {
			digest := artifactDigest(row.data)
			if err := i.add(mySQLStageRowsTable, map[string]any{"batch_id": batch, "kind": "sql065-history:" + table,
				"position": int64(position), "source_id": row.key, "data": row.data, "digest": digest}); err != nil {
				return "", nil, err
			}
			manifest[table] = append(manifest[table], [3]string{row.key, row.sourceDigest, digest})
		}
		counts[table] = len(rows)
	}
	digest, err := hashMySQLScyllaReport(manifest)
	if err != nil {
		return "", nil, err
	}
	i.historicalSHA256, i.historicalRows = digest, maps.Clone(counts)
	return digest, counts, nil
}
