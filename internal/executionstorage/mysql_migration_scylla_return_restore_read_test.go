// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestScyllaMySQLRestoreBaselineUsesNativeIssueManifest(t *testing.T) {
	const project = "Project-é"
	const snapshot = "sealed-snapshot"
	source := ScyllaMySQLReverseSourceProof{Format: ScyllaMySQLReverseNativeIssueFormat, ProjectID: project}
	row := func(table string, values map[string]any) MySQLReverseStageRow {
		t.Helper()
		relations := scyllaMySQLReverseRelations(source.Format)
		index := slices.IndexFunc(relations, func(relation mysqlReverseRelation) bool { return relation.name == table })
		if index < 0 {
			t.Fatalf("missing relation %s", table)
		}
		cells := make(map[string]any, len(relations[index].columns))
		for _, column := range relations[index].columns {
			cells[column] = values[column]
		}
		result, err := newMySQLReverseStageRow(relations, table, cells)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	projectPayload := json.RawMessage(`{"id":"Project-é"}`)
	original := row("projects", map[string]any{"id": project, "name": nil, "payload": projectPayload})
	current := row("projects", map[string]any{"id": project, "name": "Audited name", "payload": projectPayload})
	artifacts := []MySQLReverseStageRow{
		row("run_artifacts", map[string]any{"id": "same-artifact", "run_id": "Run-A"}),
		row("run_artifacts", map[string]any{"id": "same-artifact", "run_id": "run-a"}),
	}
	attempts := []MySQLReverseStageRow{
		row("issue_dispatch_attempts", map[string]any{"task_id": "Task-A", "generation": int64(1)}),
		row("issue_dispatch_attempts", map[string]any{"task_id": "Task-A", "generation": int64(2)}),
	}
	var relationsRead []string
	baseline, err := reconstructScyllaMySQLRestoreBaseline(source, []MySQLReverseStageRow{original},
		func(relation mysqlReverseRelation) ([]MySQLReverseStageRow, error) {
			relationsRead = append(relationsRead, relation.name)
			switch relation.name {
			case "projects":
				if !strings.Contains(relation.selectRows, "CAST(`id` AS BINARY)") {
					t.Fatal("project identity is not read as exact bytes")
				}
				return []MySQLReverseStageRow{current}, nil
			case "run_artifacts":
				if !strings.HasSuffix(relation.selectRows, "ORDER BY CAST(`run_id` AS BINARY), CAST(`id` AS BINARY)") {
					t.Fatal("native artifact readback lost its binary Run-scoped key")
				}
				return artifacts, nil
			case "issue_dispatch_attempts":
				if !strings.HasSuffix(relation.selectRows, "ORDER BY CAST(`task_id` AS BINARY), `generation`") {
					t.Fatal("native Issue readback lost its binary Task identity and generation")
				}
				return attempts, nil
			}
			return nil, nil
		})
	if err != nil || len(relationsRead) != len(reverseManifestRelations)+1 {
		t.Fatalf("incomplete native restore readback: %v", err)
	}
	want, _, _, err := BindScyllaMySQLReverseStageRows(source, snapshot, slices.Concat([]MySQLReverseStageRow{original}, artifacts, attempts))
	if err != nil {
		t.Fatal(err)
	}
	got, counts, _, err := BindScyllaMySQLReverseStageRows(source, snapshot, baseline)
	if err != nil || got != want || counts["run_artifacts"] != 2 || counts["issue_dispatch_attempts"] != 2 {
		t.Fatalf("reconstructed native restore baseline did not reproduce the typed digest: %v", err)
	}
}

func TestScyllaMySQLRestoreBaselineRejectsMalformedProjectRows(t *testing.T) {
	const project = "project"
	original := MySQLReverseStageRow{Table: "projects", Columns: []string{"id", "name"}, Values: []any{project, "Original"}}
	for _, test := range []struct {
		name string
		rows []MySQLReverseStageRow
	}{
		{"missing project", nil},
		{"duplicate project", []MySQLReverseStageRow{original, original}},
		{"missing id column", []MySQLReverseStageRow{{Table: "projects", Columns: []string{"name"}, Values: []any{"Current"}}}},
		{"missing name value", []MySQLReverseStageRow{{Table: "projects", Columns: original.Columns, Values: []any{project}}}},
		{"different binary id", []MySQLReverseStageRow{{Table: "projects", Columns: original.Columns, Values: []any{"Project", "Current"}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := reconstructScyllaMySQLRestoreBaseline(ScyllaMySQLReverseSourceProof{ProjectID: project}, []MySQLReverseStageRow{original},
				func(relation mysqlReverseRelation) ([]MySQLReverseStageRow, error) {
					if relation.name == "projects" {
						return test.rows, nil
					}
					return nil, nil
				})
			if err == nil {
				t.Fatal("accepted a malformed candidate project row")
			}
		})
	}
}
