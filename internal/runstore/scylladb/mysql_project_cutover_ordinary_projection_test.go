// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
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

func TestCutoverOrdinaryRunnerTaskPreservesSparseEventClock(t *testing.T) {
	const taskID = "original-terminal-task"
	native := func(cursor int64, cells map[string][]byte) ScyllaMySQLReverseNativeRow {
		row := ScyllaMySQLReverseNativeRow{
			Table:   taskAuthorityTable,
			Columns: []string{`"task_id"`, `"cursor"`},
			Cells:   [][]byte{[]byte(taskID), binary.BigEndian.AppendUint64(nil, uint64(cursor))},
		}
		for column, value := range cells {
			row.Columns = append(row.Columns, fmt.Sprintf("%q", column))
			row.Cells = append(row.Cells, value)
		}
		return row
	}
	bigint := func(value int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(value)) }
	authority := native(0, map[string][]byte{
		"runner_id": []byte("original-runner"), "run_id": []byte("original-run"), "node_id": []byte("shell"),
		"provider": []byte("terminal"), "task_status": []byte(domain.RunnerTaskSuccess),
		"lease_until_ms": bigint(0), "lease_expired": {0}, "attempt": bigint(1), "max_attempts": bigint(1),
		"created_ms": bigint(100), "started_ms": bigint(110), "updated_ms": bigint(200), "completed_ms": bigint(200),
		"task_version": bigint(4), "event_cursor": bigint(3), "operation_id": append([]byte{1}, make([]byte, 15)...),
		"input_payload": []byte(`{"command":"printf proof"}`), "result_payload": []byte(`{"exitCode":0}`),
	})
	instant := time.Date(2026, 12, 1, 3, 5, 7, 123456789, time.UTC)
	eventRow := func(cursor, sequence int64) ScyllaMySQLReverseNativeRow {
		t.Helper()
		body, err := json.Marshal(domain.RunnerTaskEvent{Seq: sequence, Type: "stdout", Data: "original payload", Ts: instant})
		if err != nil {
			t.Fatal(err)
		}
		return native(cursor, map[string][]byte{"event_payload": body})
	}
	one, three := eventRow(1, 1), eventRow(3, 3)
	oneMarker, threeMarker := native(-1, nil), native(-3, nil)
	all := []ScyllaMySQLReverseNativeRow{three, oneMarker, authority, threeMarker, one}
	state, events, err := readCutoverRunnerTask(taskID, all)
	if err != nil {
		t.Fatal(err)
	}
	task, err := state.task()
	if err != nil {
		t.Fatal(err)
	}
	projected, err := projectCutoverRunnerRows(task, events)
	if err != nil {
		t.Fatal(err)
	}
	digest, counts, rows, err := executionstorage.BindScyllaMySQLRunnerHistoryRows([]string{"approved archive"}, projected)
	if err != nil || counts["runner_tasks"] != 1 || counts["runner_task_events"] != 2 || len(digest) != 64 {
		t.Fatalf("exact Runner task rows did not bind: %v", err)
	}
	wantSequences := []int64{1, 3}
	for i, row := range rows[1:] {
		seq := slices.Index(row.Columns, "seq")
		clock := slices.Index(row.Columns, "ts_exact_utc")
		if seq < 0 || clock < 0 || row.Values[seq] != wantSequences[i] || row.Values[clock] != instant.Format(time.RFC3339Nano) {
			t.Fatal("projection changed sparse event sequence or original precision")
		}
	}
	for name, partition := range map[string][]ScyllaMySQLReverseNativeRow{
		"duplicate authority":     {authority, authority, oneMarker, one, threeMarker, three},
		"duplicate event":         {authority, oneMarker, one, threeMarker, three, three},
		"missing marker":          {authority, one, threeMarker, three},
		"missing terminal cursor": {authority, oneMarker, one},
		"late event":              {authority, oneMarker, one, threeMarker, eventRow(4, 4)},
		"changed sequence":        {authority, oneMarker, one, threeMarker, eventRow(3, 2)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := readCutoverRunnerTask(taskID, partition); err == nil {
				t.Fatal("unproved Runner events were accepted")
			}
		})
	}
}

func TestCutoverOrdinaryProjectionKeepsArchivedWorkflowRevision(t *testing.T) {
	now := time.Date(2026, 12, 1, 2, 3, 4, 0, time.UTC)
	archived := domain.WorkflowDefinition{
		ID: "ordinary-workflow", ProjectID: "ordinary-project", Version: 1, Revision: 3,
		Status: "published", PublishedRevision: 3, AutoSelectSandbox: true, CreatedAt: now, UpdatedAt: now,
		Nodes: []domain.WorkflowNode{{ID: "proof", Type: "script", Script: "printf original"}},
	}
	newHead := archived
	newHead.Revision, newHead.PublishedRevision = 4, 4
	newHead.Nodes = slices.Clone(archived.Nodes)
	newHead.Nodes[0].Script = "printf current"
	native := func(key int, workflow domain.WorkflowDefinition) ScyllaMySQLReverseNativeRow {
		t.Helper()
		body, err := json.Marshal(workflow)
		if err != nil {
			t.Fatal(err)
		}
		integer := func(value int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(value)) }
		long := func(value int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(value)) }
		return ScyllaMySQLReverseNativeRow{
			Columns: []string{`"workflow_id"`, `"generic"`, `"deleted"`, `"operation_id"`, `"revision_key"`,
				`"row_version"`, `"generation"`, `"revision"`, `"project_id"`, `"payload"`},
			Cells: [][]byte{[]byte(workflow.ID), {0}, {0}, append([]byte{1}, make([]byte, 15)...),
				integer(key), long(9), long(1), integer(workflow.Revision), []byte(workflow.ProjectID), body},
		}
	}
	first := domain.Run{ID: "ordinary-run-a", WorkflowID: archived.ID, WorkflowSnapshot: archived,
		ExecutionContext: domain.TelemetryContext{ProjectID: archived.ProjectID, WorkflowID: archived.ID, WorkflowVersion: archived.Version}}
	first.WorkflowSnapshot.SandboxProfileID = "resolved-sandbox"
	second := first
	second.ID = "ordinary-run-b"
	head, history := native(0, newHead), native(archived.Revision, archived)
	runs := map[string]domain.Run{first.ID: first, second.ID: second}
	workflows, inline, err := cutoverOrdinaryWorkflowRevisions(runs, []ScyllaMySQLReverseNativeRow{head, history})
	if err != nil || inline != 0 || len(workflows) != 1 || workflows[0].Revision != archived.Revision || workflows[0].Nodes[0].Script != archived.Nodes[0].Script {
		t.Fatalf("ordinary history was displaced by the current workflow: %v", err)
	}
	legacy := first
	legacy.ExecutionContext.WorkflowID, legacy.ExecutionContext.WorkflowVersion = "", 0
	runs[first.ID] = legacy
	if definitions, inline, err := cutoverOrdinaryWorkflowRevisions(runs, []ScyllaMySQLReverseNativeRow{head, history}); err != nil ||
		inline != 0 || len(definitions) != 1 || definitions[0].Revision != archived.Revision ||
		runs[first.ID].ExecutionContext.WorkflowID != "" || runs[first.ID].ExecutionContext.WorkflowVersion != 0 {
		t.Fatalf("legacy Run did not keep its original context and frozen revision: %v", err)
	}
	inlineRun := legacy
	inlineRun.WorkflowID, inlineRun.WorkflowSnapshot.ID = "inline-workflow", "inline-workflow"
	inlineRun.WorkflowSnapshot.Version, inlineRun.WorkflowSnapshot.Revision = 0, 0
	inlineRun.WorkflowSnapshot.PublishedRevision, inlineRun.WorkflowSnapshot.Status = 0, ""
	runs[inlineRun.ID] = inlineRun
	if definitions, inline, err := cutoverOrdinaryWorkflowRevisions(runs, []ScyllaMySQLReverseNativeRow{head, history}); err != nil ||
		inline != 1 || len(definitions) != 1 || definitions[0].ID != archived.ID {
		t.Fatalf("inline legacy workflow incorrectly required or created a catalog revision: %v", err)
	}
	inlineRun.WorkflowSnapshot.Status = "published"
	if _, _, err := cutoverOrdinaryWorkflowRevisions(map[string]domain.Run{inlineRun.ID: inlineRun}, nil); !errors.Is(err, errCutoverFamilyWorkflow) {
		t.Fatalf("accepted a claimed publication with no exact revision: %v", err)
	}
	runs[first.ID] = legacy
	for name, context := range map[string]domain.TelemetryContext{
		"partial":            {ProjectID: archived.ProjectID, WorkflowID: archived.ID},
		"different workflow": {ProjectID: archived.ProjectID, WorkflowID: "other", WorkflowVersion: archived.Version},
		"different version":  {ProjectID: archived.ProjectID, WorkflowID: archived.ID, WorkflowVersion: archived.Version + 1},
	} {
		t.Run(name, func(t *testing.T) {
			inconsistent := first
			inconsistent.ExecutionContext = context
			if _, _, err := cutoverOrdinaryWorkflowRevisions(map[string]domain.Run{first.ID: inconsistent}, []ScyllaMySQLReverseNativeRow{history}); !errors.Is(err, errCutoverFamilyWorkflow) {
				t.Fatalf("accepted inconsistent workflow scope: %v", err)
			}
		})
	}
	if _, _, err := cutoverOrdinaryWorkflowRevisions(runs, []ScyllaMySQLReverseNativeRow{head}); !errors.Is(err, errCutoverFamilyWorkflow) {
		t.Fatalf("current head satisfied an absent original revision: %v", err)
	}
	conflict := archived
	conflict.Nodes = newHead.Nodes
	if _, _, err := cutoverOrdinaryWorkflowRevisions(runs, []ScyllaMySQLReverseNativeRow{native(0, conflict), history}); !errors.Is(err, errCutoverFamilyWorkflow) {
		t.Fatalf("conflicting archived workflow copies were accepted: %v", err)
	}
	second.ExecutionContext.ProjectID = "other-project"
	runs[second.ID] = second
	if _, _, err := cutoverOrdinaryWorkflowRevisions(runs, []ScyllaMySQLReverseNativeRow{history}); !errors.Is(err, errCutoverFamilyWorkflow) {
		t.Fatalf("another project accepted the private archived workflow: %v", err)
	}
}

func TestCutoverOrdinaryProjectionKeepsRunScopedApprovalArtifacts(t *testing.T) {
	now := time.Date(2026, 12, 1, 2, 3, 4, 0, time.UTC)
	decision := fixedNativeApprovalEvidence{NodeID: "gate", Decision: &fixedNativeApprovalDecision{
		Approver: domain.NodeApproval{UserID: 12, Attempt: 1}, Decided: now.UnixMilli(),
		Blob: domain.ArtifactBlob{ID: "matching-decision-content", Size: 8, SHA256: strings.Repeat("f", 64)},
	}}
	codec := &scyllaReverseCodec{projection: map[string]int{}, widths: map[string]int{}, widening: map[string]int{}}
	for _, run := range []string{"ordinary-run-b", "ordinary-run-a"} {
		if err := codec.addArtifactRow(decision.artifact(run)); err != nil {
			t.Fatal(err)
		}
	}
	binding := []string{"verified cutover"}
	if _, _, _, err := executionstorage.BindMySQLReverseStageRows(binding, codec.rows); err == nil {
		t.Fatal("legacy MySQL artifact key unexpectedly allowed the same ID in two Runs")
	}
	digest, counts, ordered, err := executionstorage.BindScyllaMySQLCutoverRunRows(binding, codec.rows)
	if err != nil || len(digest) != 64 || counts["run_artifacts"] != 2 || len(ordered) != 2 {
		t.Fatalf("native MySQL cutover did not preserve both Run-scoped artifacts: %v", err)
	}
	runColumn := slices.Index(ordered[0].Columns, "run_id")
	if runColumn < 0 || ordered[0].Values[runColumn] != "ordinary-run-a" || ordered[1].Values[runColumn] != "ordinary-run-b" {
		t.Fatal("artifact ordering did not use the physical Run-scoped key")
	}
	if _, _, _, err := executionstorage.BindScyllaMySQLCutoverRunRows(binding, append(codec.rows, codec.rows[0])); err == nil {
		t.Fatal("duplicate artifact identity was accepted within a Run")
	}
}
