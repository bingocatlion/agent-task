// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestScyllaReverseNativeIssueSQLDigestBindsFormatAndGeneration(t *testing.T) {
	cells := map[string]any{
		"task_id": strings.Repeat("a", 75), "generation": int64(1),
		"issue_id": "issue", "issue_sequence": int64(4), "project_id": "project", "workflow_id": "workflow",
		"state": "started", "run_id": "run", "actor_id": int64(0), "reason": "",
		"finished_at": "2026-10-03T09:18:07.654912345Z", "reservation": json.RawMessage(`{"dispatchGeneration":1}`),
	}
	makeRow := func() MySQLReverseStageRow {
		t.Helper()
		row, err := newMySQLReverseStageRow(scyllaMySQLReverseRelations(ScyllaMySQLReverseNativeIssueFormat), "issue_dispatch_attempts", cells)
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	bind := func(format int, row MySQLReverseStageRow) string {
		t.Helper()
		sum, counts, _, err := BindScyllaMySQLReverseStageRows(ScyllaMySQLReverseSourceProof{Format: format, ProjectID: "project"},
			strings.Repeat("b", 64), []MySQLReverseStageRow{row})
		if err != nil || counts["issue_dispatch_attempts"] != 1 {
			t.Fatalf("cannot bind native Task evidence in format %d: %v", format, err)
		}
		return sum
	}
	first := makeRow()
	native := bind(ScyllaMySQLReverseNativeIssueFormat, first)
	if native == bind(ScyllaMySQLReverseIssueDispatchFormat, first) {
		t.Fatal("native Issue reverse reused the original-only digest domain")
	}
	cells["generation"] = int64(2)
	if native == bind(ScyllaMySQLReverseNativeIssueFormat, makeRow()) {
		t.Fatal("native Issue reverse digest did not bind the SQL generation")
	}
	if _, _, _, err := BindScyllaMySQLReverseStageRows(ScyllaMySQLReverseSourceProof{}, "", []MySQLReverseStageRow{first}); err == nil {
		t.Fatal("legacy format accepted a native Issue ledger relation")
	}
}

func TestScyllaReverseNativeIssueSQLScopesArtifactKeysByRun(t *testing.T) {
	format := ScyllaMySQLReverseNativeIssueFormat
	relations := scyllaMySQLReverseRelations(format)
	artifact := relations[slices.IndexFunc(relations, func(relation mysqlReverseRelation) bool {
		return relation.name == scyllaMySQLReverseArtifactTable
	})]
	row := func(run string) MySQLReverseStageRow {
		t.Helper()
		cells := map[string]any{}
		for _, column := range artifact.columns {
			cells[column] = nil
		}
		cells["run_id"], cells["id"] = run, "same-native-approval-artifact"
		result, err := newMySQLReverseStageRow(relations, artifact.name, cells)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	rows := []MySQLReverseStageRow{row("run-b"), row("run-a")}
	if _, counts, ordered, err := bindMySQLReverseStageRows(relations, nil, rows); err != nil || counts[artifact.name] != 2 ||
		ordered[0].Values[1] != "run-a" {
		t.Fatalf("v3 artifact coordinates did not retain both Runs in SQL order: %v", err)
	}
	if _, _, _, err := bindMySQLReverseStageRows(relations, nil, []MySQLReverseStageRow{row("run-a"), row("run-a")}); err == nil {
		t.Fatal("v3 accepted the same artifact coordinate within one Run")
	}
	if _, _, _, err := bindMySQLReverseStageRows(scyllaMySQLReverseRelations(ScyllaMySQLReverseIssueDispatchFormat), nil, rows); err == nil {
		t.Fatal("v2 did not retain its original global artifact key")
	}
}
