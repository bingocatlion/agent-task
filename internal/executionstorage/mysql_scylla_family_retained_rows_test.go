// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestPartitionScyllaMySQLRetainedRowsUsesPhysicalKeysAndCanonicalCells(t *testing.T) {
	relations := mysqlReverseRelationsFor([]reverseManifestRelation{{
		name: "run_artifacts", columns: "run_id:s id:s payload:j", order: "run_id, id",
	}})
	row := func(run, id, payload string) MySQLReverseStageRow {
		t.Helper()
		return MySQLReverseStageRow{Table: "run_artifacts", Columns: []string{"run_id", "id", "payload"},
			Values: []any{run, id, json.RawMessage(payload)}}
	}
	prior := row("old-run", "same-artifact-id", `{"b":2,"a":1}`)
	same := row("old-run", "same-artifact-id", `{"a":1,"b":2}`)
	newRow := row("new-run", "same-artifact-id", `{"a":3}`)
	owned, shared, err := partitionScyllaMySQLRetainedRows(relations, []MySQLReverseStageRow{prior}, []MySQLReverseStageRow{same, newRow})
	if err != nil || len(owned) != 1 || owned[0].Values[0] != "new-run" || len(shared) != 1 || shared["run_artifacts"] != 1 {
		t.Fatalf("could not distinguish the original artifact from a separate Run's artifact: %v", err)
	}
	changed := row("old-run", "same-artifact-id", `{"a":3}`)
	if owned, shared, err := partitionScyllaMySQLRetainedRows(relations, []MySQLReverseStageRow{prior}, []MySQLReverseStageRow{changed}); err == nil || !strings.Contains(err.Error(), "run_artifacts.payload") || owned != nil || shared != nil {
		t.Fatalf("changed predecessor data was treated as shareable: %v", err)
	}
	invalid := same
	invalid.Columns = slices.Clone(same.Columns)
	invalid.Columns[0] = "project_id"
	if _, _, err := partitionScyllaMySQLRetainedRows(relations, []MySQLReverseStageRow{prior}, []MySQLReverseStageRow{invalid}); err == nil {
		t.Fatal("a noncanonical key layout was treated as shareable")
	}
}
