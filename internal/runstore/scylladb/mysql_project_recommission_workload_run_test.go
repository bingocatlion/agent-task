// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestRecommissionWorkloadTaskIndexes(t *testing.T) {
	states := map[string]scyllaTaskRow{
		"script":  {id: "script", run: "run", created: 100},
		"cleanup": {id: "cleanup", run: "run", created: 200},
	}
	fixture := func() scyllaRecommissionWorkloadRows {
		d := scyllaRecommissionWorkloadRows{byTable: make(map[string][]ScyllaMySQLReverseNativeRow)}
		for _, state := range states {
			for _, table := range []string{taskByRunTable, taskCatalogTable} {
				column, value := "run_id", []byte(state.run)
				if table == taskCatalogTable {
					column, value = "bucket", binary.BigEndian.AppendUint32(nil, uint32(taskBucket(state.id)))
				}
				row := ScyllaMySQLReverseNativeRow{Table: table,
					Columns: []string{strconv.Quote(column), strconv.Quote("created_ms"), strconv.Quote("task_id")},
					Cells:   [][]byte{value, binary.BigEndian.AppendUint64(nil, uint64(state.created)), []byte(state.id)}}
				d.byTable[table] = append(d.byTable[table], row)
			}
		}
		return d
	}
	if !matchesRecommissionTaskIndexes(fixture(), states) || matchesRecommissionTaskIndexes(fixture(), nil) {
		t.Fatal("expected the two completed task projections only after execution")
	}
	for _, table := range []string{taskByRunTable, taskCatalogTable} {
		for i := range 3 {
			d := fixture()
			d.byTable[table][0].Cells[i][0] ^= 1
			if matchesRecommissionTaskIndexes(d, states) {
				t.Fatalf("accepted changed %s key %d", table, i)
			}
		}
		d := fixture()
		d.byTable[table][1] = d.byTable[table][0]
		if matchesRecommissionTaskIndexes(d, states) {
			t.Fatalf("accepted duplicate %s row", table)
		}
		d.byTable[table] = d.byTable[table][:1]
		if matchesRecommissionTaskIndexes(d, states) {
			t.Fatalf("accepted missing %s row", table)
		}
	}
}

func TestRecommissionWorkloadTaskOutput(t *testing.T) {
	exit := 0
	task := domain.RunnerTask{ExitCode: &exit, Result: "ok", Outputs: &domain.RunnerTaskOutputs{WorkspaceIdentity: "workspace"}}
	check := func(want bool) {
		t.Helper()
		result, err := encodeRunnerTaskCompletion(task.ExitCode, task.Result, task.Error, task.Artifacts, task.Outputs)
		if err != nil || validRecommissionTaskResult(scyllaTaskRow{result: result}, task, "workspace") != want {
			t.Fatalf("unexpected task output result, want %v: %v", want, err)
		}
	}
	check(true)
	task.Outputs.Facts = &domain.RunnerWorkspaceFacts{FrontendEvidence: "no frontend"}
	check(true)
	task.Action = domain.RunnerTaskActionCleanupRun
	check(false)
	task.Action = ""
	task.Outputs.Facts = nil
	task.Outputs.WorkspaceIdentity = "other"
	check(false)
	task.Outputs.WorkspaceIdentity = "workspace"
	task.Outputs.Files = map[string]string{"extra": "file"}
	check(false)
	task.Outputs.Files = nil
	exit = 1
	check(false)
}

func TestRecommissionWorkloadRunLifecycle(t *testing.T) {
	now := time.Unix(123, 0).UTC()
	cmd := runCommand{run: domain.Run{ID: "run", CreatedAt: now, UpdatedAt: now, Revision: 1, Status: "queued"}, serverNow: now}
	ticket := FixedAdmissionTicket{OperationID: admissionOperation("run", 0, "enqueue")}
	evidence := fixedRunAdmissionEvidence{Queued: &ticket}
	cmd.fixedAdmission = &evidence
	cmd.run = fixedRunAdmissionEvent(cmd, evidence, ticket, "run.queue_ticket", "queued").run
	if !validRecommissionRunEvents(cmd) {
		t.Fatal("missing queued lifecycle")
	}
	held := FixedAdmissionTicket{OperationID: admissionOperation("run", 1, "reserve")}
	evidence.Held = &held
	cmd.run = fixedRunAdmissionEvent(cmd, evidence, held, "run.admitted", "held").run
	cmd.nativeScript = &fixedNativeScriptEvidence{TaskID: "script", NodeID: "shell"}
	appendFixedNativeScriptEvent(&cmd.run, *cmd.nativeScript, now, "node.started", "started")
	appendFixedNativeScriptEvent(&cmd.run, *cmd.nativeScript, now, "node.succeeded", "done")
	released := FixedAdmissionTicket{OperationID: admissionOperation("run", 1, "release")}
	evidence.Settled = &released
	cmd.workspaceCleanup = &fixedNativeCleanupEvidence{}
	cmd.run = fixedRunAdmissionEvent(cmd, evidence, released, "run.admission_released", "released").run
	cmd.run.Status = "succeeded"
	if !validRecommissionRunEvents(cmd) {
		t.Fatal("missing clean execution lifecycle")
	}
	cmd.run.Events[2].NodeID = "other"
	if validRecommissionRunEvents(cmd) {
		t.Fatal("accepted foreign script event")
	}
}

func TestRecommissionWorkloadTaskDiagnostics(t *testing.T) {
	at := time.Unix(100, 123).UTC()
	events := []domain.RunnerTaskEvent{
		{Seq: 1, Type: "stdout", Data: "first", Ts: at},
		{Seq: 2, Type: "stdout", Data: "second", Ts: at.Add(time.Millisecond)},
	}
	script := domain.RunnerTask{ID: "script", Result: "first\nsecond"}
	state := scyllaTaskRow{id: script.ID, attempt: 1, eventCursor: 2, version: 6}
	capture := func(id string, events []domain.RunnerTaskEvent) []ScyllaMySQLReverseNativeRow {
		t.Helper()
		var rows []ScyllaMySQLReverseNativeRow
		for _, event := range events {
			body, err := json.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			for _, cursor := range []int64{-event.Seq, event.Seq} {
				row := ScyllaMySQLReverseNativeRow{Table: taskAuthorityTable,
					Columns: []string{strconv.Quote("cursor"), strconv.Quote("task_id"), strconv.Quote("event_payload"), strconv.Quote("run_id")},
					Cells:   [][]byte{binary.BigEndian.AppendUint64(nil, uint64(cursor)), []byte(id), nil, nil}}
				if cursor > 0 {
					row.Cells[2] = body
				}
				rows = append(rows, row)
			}
		}
		return rows
	}
	rows := capture(script.ID, events)
	if !matchesRecommissionTaskEvents(state, script, rows, events) {
		t.Fatal("rejected paired script diagnostics")
	}
	reject := func(label string, change func([]ScyllaMySQLReverseNativeRow)) {
		t.Helper()
		rows := capture(script.ID, events)
		change(rows)
		if matchesRecommissionTaskEvents(state, script, rows, events) {
			t.Fatalf("accepted %s", label)
		}
	}
	reject("duplicate marker", func(rows []ScyllaMySQLReverseNativeRow) { rows[2] = rows[0] })
	reject("missing event", func(rows []ScyllaMySQLReverseNativeRow) { rows[1].Cells[2] = nil })
	reject("foreign partition", func(rows []ScyllaMySQLReverseNativeRow) { rows[1].Cells[1] = []byte("cleanup") })
	reject("empty marker payload", func(rows []ScyllaMySQLReverseNativeRow) { rows[0].Cells[2] = []byte{} })
	reject("event with header field", func(rows []ScyllaMySQLReverseNativeRow) { rows[1].Cells[3] = []byte("run") })
	reject("wrong event sequence", func(rows []ScyllaMySQLReverseNativeRow) { rows[3].Cells[2] = rows[1].Cells[2] })
	reject("out-of-range marker", func(rows []ScyllaMySQLReverseNativeRow) { rows[0].Cells[0] = binary.BigEndian.AppendUint64(nil, 3) })
	changed := append([]domain.RunnerTaskEvent(nil), events...)
	changed[1].Data = "other"
	if matchesRecommissionTaskEvents(state, script, rows, changed) ||
		matchesRecommissionTaskEvents(state, script, capture(script.ID, changed), changed) ||
		matchesRecommissionTaskEvents(state, script, rows[:2], events[:1]) {
		t.Fatal("accepted changed serial events, detached stdout or incorrect header cursor")
	}

	cleanup := domain.RunnerTask{ID: "cleanup", Action: domain.RunnerTaskActionCleanupRun}
	state = scyllaTaskRow{id: cleanup.ID, attempt: 1, version: 5}
	if !matchesRecommissionTaskEvents(state, cleanup, nil, nil) {
		t.Fatal("lost support for legacy no-event cleanup")
	}
	cleanup.Result = "run sandbox and workspace removed"
	if matchesRecommissionTaskEvents(state, cleanup, nil, nil) {
		t.Fatal("accepted a cleanup diagnostic without its event")
	}
	state.eventCursor, state.version = 1, 6
	events = []domain.RunnerTaskEvent{{Seq: 1, Type: "system", Data: cleanup.Result, Ts: at}}
	if !matchesRecommissionTaskEvents(state, cleanup, capture(cleanup.ID, events), events) {
		t.Fatal("rejected standard cleanup result and event")
	}
	events[0].Type = "stdout"
	if matchesRecommissionTaskEvents(state, cleanup, capture(cleanup.ID, events), events) {
		t.Fatal("accepted a non-system cleanup event")
	}
	events[0].Type, events[0].Data, cleanup.Result = "system", "unrelated", "unrelated"
	if matchesRecommissionTaskEvents(state, cleanup, capture(cleanup.ID, events), events) {
		t.Fatal("accepted a foreign cleanup result and event")
	}
}
