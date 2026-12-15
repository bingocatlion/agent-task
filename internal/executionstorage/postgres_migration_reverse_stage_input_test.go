// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestPostgresReverseStageJSONNumbers(t *testing.T) {
	for _, tc := range []struct {
		value string
		exact bool
	}{
		{`{"ids":[-9223372036854775808,9007199254740993,18446744073709551615]}`, true},
		{`{"amount":[0.125,-0.5,3.75]}`, true},
		{`{"text":"18446744073709551616","zero":0,"empty":null,"active":false}`, true},
		{`{"id":18446744073709551616}`, false},
		{`{"id":-9223372036854775809}`, false},
		{`{"amount":[0.125,9007199254740993.5]}`, false},
		{`{"amount":0.1}`, false},
		{`{"amount":1e400}`, false},
	} {
		decoder := json.NewDecoder(strings.NewReader(tc.value))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			t.Fatal(err)
		}
		if actual := postgresReverseStageJSONNumbers(value); actual != tc.exact {
			t.Errorf("exact representation for %s = %v, want %v", tc.value, actual, tc.exact)
		}
	}
}

func TestPostgresReverseIssueDispatchManifestKeepsV1OrderAndTypedReceipt(t *testing.T) {
	v1 := reverseManifestRelationsForFormat(postgresReverseMigrationFormat)
	v2 := reverseManifestRelationsForFormat(postgresReverseIssueDispatchMigrationFormat)
	if len(v2) != len(v1)+1 || !slices.Equal(v2[:len(v1)], v1) || reverseManifestRelationsForFormat("unknown") != nil {
		t.Fatal("reverse manifest versions must preserve v1 relation order")
	}
	relation := v2[len(v1)]
	if relation.name != "issue_dispatch_attempts" || relation.order != `task_id COLLATE "C", generation` || relation.filter != "" {
		t.Fatalf("unexpected Issue dispatch relation: %+v", relation)
	}
	fields := strings.Fields(relation.columns)
	const finished = "2026-12-15T00:00:01.123456789Z"
	packed := []any{"task", json.Number("2"), "issue", json.Number("15"), "project", "workflow", "abandoned", "",
		json.Number("9007199254740993"), "operator reason", finished, []any{map[string]any{"original": json.Number("9223372036854775807")}}}
	row, err := decodePostgresReverseStageRow(relation.name, fields, packed, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantColumns := []string{"task_id", "generation", "issue_id", "issue_sequence", "project_id", "workflow_id", "state", "run_id", "actor_id", "reason", "finished_at", "reservation"}
	wantValues := []any{"task", int64(2), "issue", int64(15), "project", "workflow", "abandoned", "", int64(9007199254740993),
		"operator reason", finished, json.RawMessage(`{"original":9223372036854775807}`)}
	if !slices.Equal(row.Columns, wantColumns) || !reflect.DeepEqual(row.Values, wantValues) {
		t.Fatalf("Issue dispatch stage did not preserve typed audit evidence: %+v", row)
	}
}

func TestPostgresReverseTaskKeepsManagedAndLegacyRunRules(t *testing.T) {
	linked := domain.Task{ID: "task", IssueID: "issue", RunID: "run", WorkflowID: "flow", Status: "completed"}
	run := &postgresReverseRun{PostgresReverseRun: PostgresReverseRun{RunID: "run", TaskID: "task", IssueID: "issue", WorkflowID: "flow", Status: "succeeded"},
		execution: domain.TelemetryContext{ProjectID: "project"}}
	if !validPostgresReverseTaskRun("project", linked, run, false) || !validPostgresReverseTaskRun("project", linked, run, true) {
		t.Fatal("ordinary legacy and managed links should both retain the original settled Run")
	}
	if validPostgresReverseTaskRun("foreign", linked, run, true) || validPostgresReverseTaskRun("project", linked, nil, true) {
		t.Fatal("managed linked Task was accepted with a foreign or missing Run")
	}
	for _, status := range []string{"abandoned", "failed"} {
		settled := domain.Task{ID: "task", IssueID: "issue", WorkflowID: "flow", Status: status}
		if !validPostgresReverseTaskRun("project", settled, nil, true) || validPostgresReverseTaskRun("project", settled, nil, false) {
			t.Fatalf("unbound %s status must have ledger evidence", status)
		}
	}
	if validPostgresReverseTaskRun("project", domain.Task{Status: "queued"}, nil, true) {
		t.Fatal("an active reservation passed reverse validation")
	}
}
