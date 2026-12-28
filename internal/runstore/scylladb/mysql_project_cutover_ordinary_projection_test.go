// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestCutoverOrdinaryProjectionKeepsIdentityAndLeaseHistory(t *testing.T) {
	const project, dispatch = "cutover-ordinary", "approved-script"
	id, err := runIDForCommand(project, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	command := runCommand{projectID: project, key: dispatch, fingerprint: strings.Repeat("f", 64)}
	now := time.Date(2026, 12, 1, 3, 5, 7, 123456789, time.UTC)
	run := domain.Run{ID: id, WorkflowID: "flow",
		WorkflowSnapshot: domain.WorkflowDefinition{ID: "flow", Nodes: []domain.WorkflowNode{{ID: "proof", Type: "script"}},
			Edges: []domain.WorkflowEdge{}},
		ExecutionContext: domain.TelemetryContext{RunID: id, ProjectID: project},
		Status:           "succeeded", AdmissionState: FixedAdmissionReleased, CreatedAt: now, UpdatedAt: now, Revision: 1,
		Nodes: map[string]*domain.NodeRun{"proof": {NodeID: "proof", Status: "succeeded", Attempt: 1}}}
	makeRow := func(run domain.Run) ScyllaMySQLReverseNativeRow {
		t.Helper()
		body, err := encodeRunGraph(run)
		if err != nil {
			t.Fatal(err)
		}
		return ScyllaMySQLReverseNativeRow{
			Columns: []string{`"run_payload"`, `"run_status"`, `"lease_generation"`, `"lease_until_ms"`},
			Cells: [][]byte{body, []byte(run.Status), binary.BigEndian.AppendUint64(nil, 11),
				binary.BigEndian.AppendUint64(nil, 0)},
		}
	}
	codec := &scyllaReverseCodec{projection: map[string]int{}, widths: map[string]int{}, widening: map[string]int{}}
	var proof MySQLScyllaCutoverOrdinaryProjectionReceipt
	got, pending, err := projectCutoverOrdinaryRun(codec, command, id, makeRow(run), &proof)
	if err != nil || pending || got.ID != id || got.Generation != 11 || len(codec.rows) != 3 {
		t.Fatalf("ordinary projection lost original run identity or generation: %v", err)
	}
	for _, check := range []struct{ table, column, want string }{
		{"runs", "id", id}, {"runs", "execution_generation", "11"},
		{"run_dispatch_keys", "run_id", id}, {"run_dispatch_keys", "dispatch_key", dispatch},
	} {
		position := slices.IndexFunc(codec.rows, func(row executionstorage.MySQLReverseStageRow) bool { return row.Table == check.table })
		if position < 0 {
			t.Fatalf("ordinary projection lacks %s", check.table)
		}
		row := codec.rows[position]
		column := slices.Index(row.Columns, check.column)
		if column < 0 || fmt.Sprint(row.Values[column]) != check.want {
			t.Fatalf("ordinary projection changed %s.%s", check.table, check.column)
		}
	}
	waiting := run
	waiting.Status = "waiting"
	if _, pending, err := projectCutoverOrdinaryRun(codec, command, id, makeRow(waiting), &proof); err != nil || !pending || len(codec.rows) != 3 {
		t.Fatalf("unsettled ordinary graph was projected: %v", err)
	}
	unverifiedLease := makeRow(run)
	unverifiedLease.Cells[3] = nil
	if _, pending, err := projectCutoverOrdinaryRun(codec, command, id, unverifiedLease, &proof); err != nil || !pending || len(codec.rows) != 3 {
		t.Fatalf("ordinary projection treated an unknown lease deadline as released: %v", err)
	}
	if _, _, err := projectCutoverOrdinaryRun(codec, command, "another-run", makeRow(run), &proof); !errors.Is(err, errCutoverOrdinaryProjection) {
		t.Fatalf("ordinary projection accepted another run identity: %v", err)
	}
}
