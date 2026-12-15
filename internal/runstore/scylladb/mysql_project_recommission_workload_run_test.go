// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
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
