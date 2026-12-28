// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"
)

const ScyllaMySQLFamilyReturnLineageTable = "execution_scylladb_family_return_lineage"

var scyllaMySQLFamilyReturnLineage = reverseManifestRelation{
	name:    ScyllaMySQLFamilyReturnLineageTable,
	columns: "child_run_id:s root_run_id:s parent_run_id:s node_id:s project_id:s workflow_id:s attempt:i operation_id:s workflow_generation:i workflow_fingerprint:s sealed:b current_attachment:b",
	order:   "child_run_id",
}

var scyllaMySQLFamilyMaterializationRelations = mysqlReverseRelationsFor(scyllaMySQLFamilyMaterializationManifest())

func scyllaMySQLFamilyMaterializationManifest() []reverseManifestRelation {
	var manifest []reverseManifestRelation
	for _, relation := range reverseManifestRelations {
		switch relation.name {
		case "run_artifacts":
			relation.order = "run_id, id"
		case "runs", "run_dispatch_keys", "run_nodes", "run_events", "run_artifact_blobs", "run_artifact_blob_chunks", "run_logs", "run_telemetry":
		default:
			continue
		}
		manifest = append(manifest, relation)
	}
	for _, relation := range scyllaMySQLRunnerHistoryManifest {
		if relation.name != "runners" {
			manifest = append(manifest, relation)
		}
	}
	return append(manifest, scyllaMySQLFamilyReturnLineage)
}

// BindScyllaMySQLCutoverRunRows uses the physical v46 destination keys,
// including the Run-scoped artifact identity installed by SQL 059.
func BindScyllaMySQLCutoverRunRows(binding []string, rows []MySQLReverseStageRow) (string, map[string]int, []MySQLReverseStageRow, error) {
	return bindMySQLReverseStageRows(scyllaMySQLFamilyMaterializationRelations, binding, rows)
}

// NewScyllaMySQLFamilyLineageRow keeps attached and sealed attempts in an
// audited SQL relation without presenting them as runnable child records.
func NewScyllaMySQLFamilyLineageRow(cells map[string]any) (MySQLReverseStageRow, error) {
	return newMySQLReverseStageRow(scyllaMySQLFamilyMaterializationRelations, ScyllaMySQLFamilyReturnLineageTable, cells)
}

type familyMaterializationRows struct {
	ordered          []MySQLReverseStageRow
	runs             []string
	tasks            []string
	closedDispatches []MySQLReverseStageRow
	digest           string
}

func bindFamilyMaterializationRows(stageSHA, projectionSHA string, rows []MySQLReverseStageRow, deletedRunIDs []string) (familyMaterializationRows, error) {
	var zero familyMaterializationRows
	binding := []string{familyMaterializationKind, stageSHA, projectionSHA}
	digest, _, ordered, err := bindMySQLReverseStageRows(scyllaMySQLFamilyMaterializationRelations, binding, rows)
	if err != nil {
		return zero, err
	}
	runs, tasks := make(map[string]bool), make(map[string]bool)
	for _, row := range ordered {
		switch row.Table {
		case "runs":
			id := familyRowString(row, "id")
			status := familyRowString(row, "status")
			if id == "" || status != "succeeded" && status != "failed" && status != "cancelled" ||
				familyRowString(row, "owner_instance_id") != "" || familyRowValue(row, "lease_until") != nil {
				return zero, errFamilyMaterialization
			}
			runs[id] = true
		case "runner_tasks":
			id := familyRowString(row, "id")
			status := familyRowString(row, "status")
			if id == "" || status != "success" && status != "failed" && status != "canceled" ||
				familyRowString(row, "lease_owner") != "" || familyRowValue(row, "lease_until") != nil {
				return zero, errFamilyMaterialization
			}
			tasks[id] = true
		}
	}
	deleted := make(map[string]bool, len(deletedRunIDs))
	for _, id := range deletedRunIDs {
		if id == "" || runs[id] || deleted[id] {
			return zero, errFamilyMaterialization
		}
		deleted[id] = true
	}
	var closedDispatches []MySQLReverseStageRow
	seenDeletions := make(map[string]bool, len(deleted))
	for _, row := range ordered {
		switch row.Table {
		case "runs":
			if parent := familyRowString(row, "quota_parent_run_id"); parent != "" && !runs[parent] {
				return zero, errFamilyMaterialization
			}
		case "runner_tasks":
			var payload struct {
				RunID string `json:"runId"`
			}
			body, ok := familyRowValue(row, "payload").(json.RawMessage)
			if !ok || json.Unmarshal(body, &payload) != nil || !runs[payload.RunID] && !deleted[payload.RunID] {
				return zero, errFamilyMaterialization
			}
		case "runner_task_events":
			if !tasks[familyRowString(row, "task_id")] {
				return zero, errFamilyMaterialization
			}
		case "run_dispatch_keys":
			id := familyRowString(row, "run_id")
			if runs[id] {
				continue
			}
			if familyRowString(row, "project_id") == "" || familyRowString(row, "dispatch_key") == "" {
				return zero, errFamilyMaterialization
			}
			fingerprint := familyRowString(row, "fingerprint")
			switch {
			case id == "" && fingerprint == "":
			case deleted[id] && !seenDeletions[id] && migrationDigestPattern.MatchString(fingerprint):
				seenDeletions[id] = true
			default:
				return zero, errFamilyMaterialization
			}
			closedDispatches = append(closedDispatches, row)
		case ScyllaMySQLFamilyReturnLineageTable:
			sealed, sealedOK := familyRowValue(row, "sealed").(bool)
			current, currentOK := familyRowValue(row, "current_attachment").(bool)
			if !sealedOK || !currentOK || !runs[familyRowString(row, "root_run_id")] || !runs[familyRowString(row, "parent_run_id")] ||
				sealed == runs[familyRowString(row, "child_run_id")] || sealed && current {
				return zero, errFamilyMaterialization
			}
		default:
			if !runs[familyRowString(row, "run_id")] {
				return zero, errFamilyMaterialization
			}
		}
	}
	if len(runs) == 0 && len(closedDispatches) == 0 || len(seenDeletions) != len(deleted) {
		return zero, errFamilyMaterialization
	}
	runScope := slices.Sorted(maps.Keys(runs))
	runScope = append(runScope, slices.Sorted(maps.Keys(deleted))...)
	return familyMaterializationRows{ordered: ordered, runs: runScope, tasks: slices.Sorted(maps.Keys(tasks)),
		closedDispatches: closedDispatches, digest: digest}, nil
}

func familyRowValue(row MySQLReverseStageRow, column string) any {
	if i := slices.Index(row.Columns, column); i >= 0 {
		return row.Values[i]
	}
	return nil
}

func familyRowString(row MySQLReverseStageRow, column string) string {
	value, _ := familyRowValue(row, column).(string)
	return value
}

// checkFamilyMaterializationCapacity checks the actual target catalog before
// any mutation. Matching a SQL type alone cannot establish that its legacy
// width holds a native identity or that the destination can store its bytes.
func checkFamilyMaterializationCapacity(ctx context.Context, tx *sql.Tx, expected familyMaterializationRows) error {
	type field struct{ table, column string }
	type length struct{ characters, bytes int64 }
	required := make(map[field]length)
	for _, row := range expected.ordered {
		for i, value := range row.Values {
			key := field{row.Table, row.Columns[i]}
			size := required[key]
			switch value := value.(type) {
			case string:
				size.characters = max(size.characters, int64(utf8.RuneCountInString(value)))
				size.bytes = max(size.bytes, int64(len(value)))
			case []byte:
				size.bytes = max(size.bytes, int64(len(value)))
			default:
				continue
			}
			required[key] = size
		}
	}
	columns, err := tx.QueryContext(ctx, `SELECT TABLE_NAME, COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND CHARACTER_OCTET_LENGTH IS NOT NULL
		ORDER BY TABLE_NAME, COLUMN_NAME`)
	if err != nil {
		return err
	}
	defer columns.Close()
	for columns.Next() {
		var key field
		var availableCharacters sql.NullInt64
		var availableBytes int64
		if err := columns.Scan(&key.table, &key.column, &availableCharacters, &availableBytes); err != nil {
			return err
		}
		if want := required[key]; want.bytes > availableBytes || availableCharacters.Valid && want.characters > availableCharacters.Int64 {
			return fmt.Errorf("MySQL family materialization target capacity insufficient for %s.%s", key.table, key.column)
		}
	}
	return columns.Err()
}

func readFamilyMaterializationRows(ctx context.Context, tx *sql.Tx, expected familyMaterializationRows) ([]MySQLReverseStageRow, error) {
	var rows []MySQLReverseStageRow
	seenDispatches := make(map[[2]string]bool)
	visit := func(row MySQLReverseStageRow) error {
		// A deleted dispatch can be found by both its original Run ID and its
		// composite key. Both reads use the same SQL snapshot and primary key.
		if row.Table == "run_dispatch_keys" {
			key := [2]string{familyRowString(row, "project_id"), familyRowString(row, "dispatch_key")}
			if seenDispatches[key] {
				return nil
			}
			seenDispatches[key] = true
		}
		if len(rows) == len(expected.ordered) {
			return errFamilyMaterialization
		}
		rows = append(rows, row)
		return nil
	}
	for _, relation := range scyllaMySQLFamilyMaterializationRelations {
		ids, scope := expected.runs, "`run_id`"
		switch relation.name {
		case "runs":
			scope = "`id`"
		case "runner_tasks":
			scope = "JSON_UNQUOTE(JSON_EXTRACT(`payload`, '$.runId'))"
		case "runner_task_events":
			ids, scope = expected.tasks, "`task_id`"
		case ScyllaMySQLFamilyReturnLineageTable:
			scope = "`root_run_id`"
		}
		query, order, _ := strings.Cut(relation.selectRows, " ORDER BY ")
		for batch := range slices.Chunk(ids, 256) {
			selected := relation
			selected.selectRows = query + " WHERE CAST(" + scope + " AS BINARY) IN (" + strings.Repeat("?,", len(batch)-1) + "?) ORDER BY " + order
			selected.selectArgs = make([]any, len(batch))
			for i, id := range batch {
				selected.selectArgs[i] = id
			}
			if err := visitMySQLReverseBaselineRelation(ctx, tx, selected, visit); err != nil {
				return nil, err
			}
		}
		if relation.name == "run_dispatch_keys" {
			for batch := range slices.Chunk(expected.closedDispatches, 256) {
				selected := relation
				selected.selectRows = query + " WHERE (CAST(`project_id` AS BINARY), CAST(`dispatch_key` AS BINARY)) IN (" +
					strings.Repeat("(?,?),", len(batch)-1) + "(?,?)) ORDER BY " + order
				selected.selectArgs = make([]any, 0, len(batch)*2)
				for _, dispatch := range batch {
					selected.selectArgs = append(selected.selectArgs, familyRowString(dispatch, "project_id"), familyRowString(dispatch, "dispatch_key"))
				}
				if err := visitMySQLReverseBaselineRelation(ctx, tx, selected, visit); err != nil {
					return nil, err
				}
			}
		}
	}
	return rows, nil
}

func verifyFamilyMaterializationRows(ctx context.Context, tx *sql.Tx, stageSHA, projectionSHA string,
	expected familyMaterializationRows, present bool,
) error {
	observed, err := readFamilyMaterializationRows(ctx, tx, expected)
	if err != nil {
		return err
	}
	if !present {
		if len(observed) != 0 {
			return errors.New("MySQL family run scope already contains data")
		}
		return nil
	}
	digest, _, _, err := bindMySQLReverseStageRows(scyllaMySQLFamilyMaterializationRelations,
		[]string{familyMaterializationKind, stageSHA, projectionSHA}, observed)
	if err != nil || digest != expected.digest || len(observed) != len(expected.ordered) {
		return errors.Join(errFamilyMaterialization, err)
	}
	return nil
}

func deleteFamilyMaterializationRow(ctx context.Context, tx *sql.Tx, row MySQLReverseStageRow) error {
	for _, relation := range scyllaMySQLFamilyMaterializationRelations {
		if row.Table != relation.name {
			continue
		}
		terms, args := make([]string, 0, len(relation.key)), make([]any, 0, len(relation.key))
		for _, column := range relation.key {
			key := quoteMySQLReverseName(column)
			if relation.kinds[slices.Index(relation.columns, column)] == "s" {
				key = "CAST(" + key + " AS BINARY)"
			}
			terms = append(terms, key+"=?")
			args = append(args, familyRowValue(row, column))
		}
		result, err := tx.ExecContext(ctx, "DELETE FROM "+quoteMySQLReverseName(relation.name)+" WHERE "+strings.Join(terms, " AND "), args...)
		if err != nil {
			return err
		}
		if count, err := result.RowsAffected(); err != nil || count != 1 {
			return fmt.Errorf("MySQL family rollback did not remove exactly one %s row", row.Table)
		}
		return nil
	}
	return errFamilyMaterialization
}
