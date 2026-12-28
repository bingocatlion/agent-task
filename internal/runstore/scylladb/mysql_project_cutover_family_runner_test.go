// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestCutoverFamilyProjectsSettledRunnerHistory(t *testing.T) {
	parent := scyllaFamilyRootFixture(t)
	child := scyllaFamilyChildFixture(parent, "call-child", "review-workflow", "verify", "")
	child.ID, child.Generation, child.Revision = "history-child", 3, 4
	child.WorkflowSnapshot.Nodes[0].ScriptLanguage, child.WorkflowSnapshot.Nodes[0].Script = "shell", "printf reviewed"
	child.Nodes["verify"].Attempt, child.Nodes["verify"].Status = 2, "succeeded"
	target := runFamilyTaskNode{RunID: child.ID, NodeID: "verify", Attempt: 1}
	task, digest, err := familyScriptSnapshot(child, parent.ID, child.ExecutionContext.ExecutionRunnerID, target)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 10, 1, 2, 3, 4, 0, time.UTC)
	receipt := runFamilyTaskReceipt{runFamilyTaskCandidate: runFamilyTaskCandidate{
		Root: parent.ID, Project: child.ExecutionContext.ProjectID, Runner: task.RunnerID,
		Node: target, TaskID: task.ID, Digest: digest, Generation: 1}, Claim: newFixedRunTestOp(t),
		LeasedMS: start.Add(-time.Second).UnixMilli(), StartedMS: start.UnixMilli(), CompletedMS: start.Add(time.Second).UnixMilli(),
		AppliedRevision: 2, Status: domain.RunnerTaskSuccess, Result: `{"result":"reviewed"}`}
	reservationTarget := target
	reservationTarget.Attempt = 2
	reservedTask, reservedDigest, err := familyScriptSnapshot(child, parent.ID, task.RunnerID, reservationTarget)
	if err != nil {
		t.Fatal(err)
	}
	reservationID := reservedTask.ID
	reservation := runFamilyTaskReceipt{runFamilyTaskCandidate: receipt.runFamilyTaskCandidate}
	reservation.Node, reservation.TaskID, reservation.Digest = reservationTarget, reservationID, reservedDigest
	event := domain.RunnerTaskEvent{Seq: 17, Data: "核对完成", Ts: start.Add(123456789 * time.Nanosecond)}
	eventKey := familyEventKey(task.ID, event.Seq)
	rawRow := func(root, id string, kind int, payload any, deadline int64) ScyllaMySQLReverseNativeRow {
		t.Helper()
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		var deadlineCell []byte
		if deadline != 0 {
			deadlineCell = binary.BigEndian.AppendUint64(nil, uint64(deadline))
		}
		return ScyllaMySQLReverseNativeRow{Columns: []string{`"root_id"`, `"entry_id"`, `"kind"`, `"payload"`, `"lease_until_ms"`},
			Cells: [][]byte{[]byte(root), []byte(id), binary.BigEndian.AppendUint32(nil, uint32(kind)), body, deadlineCell}}
	}
	rows := []ScyllaMySQLReverseNativeRow{
		rawRow(parent.ID, eventKey, runFamilyTaskEventKind, event, 0),
		rawRow(parent.ID, task.ID, runFamilyTaskKind, receipt, 0),
		rawRow(parent.ID, reservationID, runFamilyTaskKind, reservation, 0),
		rawRow(parent.ID, runFamilyCleanupKey, runFamilyCleanupKind, struct{}{}, 0),
	}
	inventory := cutoverFamilyReturnInventory{partitions: make(map[string]bool)}
	if err := inventory.capture(runFamilyTable, rows[0].Columns, recommissionCells(rows[0])); err != nil {
		t.Fatalf("event omitted from the physical archive inventory: %v", err)
	}
	runs, roots := map[string]domain.Run{child.ID: child}, map[string]string{child.ID: parent.ID}
	project, err := projectCutoverFamilyRunnerHistory(runs, roots, rows)
	if err != nil || project.receipts != 2 || len(project.rows) != 2 || len(project.receiptsSHA) != 64 {
		t.Fatalf("expected terminal history and both native receipts: count=%d rows=%d err=%v", project.receipts, len(project.rows), err)
	}
	binding := []string{project.receiptsSHA}
	first, relations, ordered, err := executionstorage.BindScyllaMySQLRunnerHistoryRows(binding, project.rows)
	if err != nil || len(first) != 64 || relations["runner_tasks"] != 1 || relations["runner_task_events"] != 1 {
		t.Fatalf("Runner rows lost their independent SQL digest or count: %v, %v", relations, err)
	}
	cell := func(row executionstorage.MySQLReverseStageRow, name string) any {
		t.Helper()
		i := slices.Index(row.Columns, name)
		if i < 0 {
			t.Fatalf("missing column %s in %s", name, row.Table)
		}
		return row.Values[i]
	}
	if cell(ordered[0], "lease_until") != nil || cell(ordered[0], "lease_owner") != "" || cell(ordered[0], "status") != domain.RunnerTaskSuccess ||
		cell(ordered[1], "seq") != event.Seq || cell(ordered[1], "data") != event.Data || cell(ordered[1], "ts_exact_utc") != event.Ts.Format(time.RFC3339Nano) {
		t.Fatal("terminal state, sparse sequence, or nanosecond event timestamp changed")
	}
	replayed, err := projectCutoverFamilyRunnerHistory(runs, roots, []ScyllaMySQLReverseNativeRow{rows[3], rows[2], rows[1], rows[0]})
	if err != nil || replayed.receiptsSHA != project.receiptsSHA {
		t.Fatalf("reordered physical scan changed the receipts: %v", err)
	}
	second, _, _, err := executionstorage.BindScyllaMySQLRunnerHistoryRows(binding, replayed.rows)
	if err != nil || second != first {
		t.Fatalf("reordered physical scan changed the SQL digest: %v", err)
	}
	for _, test := range []struct {
		name string
		rows []ScyllaMySQLReverseNativeRow
	}{
		{"orphan event", rows[:1]},
		{"cross-family event", []ScyllaMySQLReverseNativeRow{rows[1], rawRow("other-root", eventKey, runFamilyTaskEventKind, event, 0)}},
		{"wrong sequence", []ScyllaMySQLReverseNativeRow{rows[1], rawRow(parent.ID, familyEventKey(task.ID, 19), runFamilyTaskEventKind, event, 0)}},
		{"stale reservation event", []ScyllaMySQLReverseNativeRow{rows[2], rawRow(parent.ID, familyEventKey(reservationID, event.Seq), runFamilyTaskEventKind, event, 0)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := projectCutoverFamilyRunnerHistory(runs, roots, test.rows); !errors.Is(err, errCutoverFamilyRunner) {
				t.Fatalf("invalid Runner history accepted: %v", err)
			}
		})
	}
}
