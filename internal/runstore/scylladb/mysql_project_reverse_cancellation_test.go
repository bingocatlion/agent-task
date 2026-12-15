// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestScyllaReverseNeverLeasedCancellation(t *testing.T) {
	run, dispatch := coordinatorRun("reverse-cancel", 8)
	id, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil {
		t.Fatal(err)
	}
	run.ID, run.ExecutionContext.RunID, run.Status, run.Generation, run.AdmissionState = id, id, "cancelled", 1, FixedAdmissionReleased
	run.WorkflowSnapshot.Nodes[0].Type, run.WorkflowSnapshot.Nodes[0].Script = "script", "pwd"
	node := run.Nodes["gate"]
	node.Status, node.Attempt, node.Provider = run.Status, 1, "terminal"
	node.StartedAt, node.FinishedAt = time.UnixMilli(100), time.UnixMilli(200)
	task, err := BuildFixedNativeScriptTask(run)
	if err != nil {
		t.Fatal(err)
	}
	input, err := encodeTaskInput(task)
	if err != nil {
		t.Fatal(err)
	}
	queued := FixedAdmissionTicket{RunnerID: task.RunnerID, RunID: id, Sequence: 1, Epoch: 1, Version: 1, State: FixedAdmissionQueued, OperationID: admissionOperation(id, 1, "queued")}
	held := queued
	held.Version, held.State, held.OperationID = 2, FixedAdmissionHeld, admissionOperation(id, 1, "held")
	released := held
	released.Version, released.State, released.OperationID = 3, FixedAdmissionReleased, noWorkspaceRelease(held)
	admission := fixedRunAdmissionEvidence{RunnerID: task.RunnerID, Queued: &queued, Held: &held, Settled: &released}
	claim := workerClaimEvidence{Guard: testWorkerClaimGuard(t, id, 1), Ticket: held, WorkerID: "worker", State: FixedWorkerClaimGranted, DeadlineMS: 500, LeaseUntilMS: 600}
	script := fixedNativeScriptEvidence{TaskID: task.ID, RunnerID: task.RunnerID, NodeID: task.NodeID, PreparedMS: 100, Input: input,
		Result: &fixedNativeScriptResult{TaskVersion: 3, TaskOperation: admissionOperation(id, 1, "task"), WorkerID: claim.WorkerID, Generation: 1}}
	run.Events = nil
	run = fixedRunAdmissionEvent(runCommand{run: run, serverNow: node.StartedAt}, admission, held, "run.cancel_requested", "").run
	appendFixedNativeScriptEvent(&run, script, node.FinishedAt, "node.cancelled", "")
	run = fixedRunAdmissionEvent(runCommand{run: run}, admission, released, "run.admission_released", "").run
	marshal := func(value any) []byte {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	read := func() (scyllaReconciliationRun, error) {
		graph, err := encodeRunGraph(run)
		if err != nil {
			t.Fatal(err)
		}
		row := ScyllaMySQLReverseNativeRow{}
		for key, value := range map[string][]byte{
			"command_id": []byte(id[len(runIDPrefix):]), "dispatch_key": []byte(dispatch.DispatchKey), "fingerprint": []byte(dispatch.Fingerprint),
			"project_id": []byte(dispatch.ProjectID), "command_state": []byte(commandActive), "run_status": []byte(run.Status), "run_payload": graph,
			"lease_generation": binary.BigEndian.AppendUint64(nil, 1), "lease_until_ms": make([]byte, 8),
			"worker_claim": marshal(claim), "worker_claim_until_ms": binary.BigEndian.AppendUint64(nil, 500),
			"fixed_admission": marshal(admission), "native_script": marshal(script),
		} {
			row.Columns = append(row.Columns, "\""+key+"\"")
			row.Cells = append(row.Cells, value)
		}
		return readScyllaReconciliationRun(dispatch.ProjectID, row, nil)
	}
	item, err := read()
	if err != nil {
		t.Fatal(err)
	}
	state := scyllaTaskRow{id: task.ID, runner: task.RunnerID, run: id, node: task.NodeID, provider: "terminal", status: domain.RunnerTaskCanceled,
		maxAttempts: 1, created: 100, updated: 200, completed: 200, version: 3, operation: script.Result.TaskOperation, input: input, result: []byte("{}")}
	evidence := scyllaReconciliationEvidence{runs: map[string]scyllaReconciliationRun{id: item},
		runners: map[string]domain.Runner{task.RunnerID: {ID: task.RunnerID, OwnerUserID: 8}},
		tasks:   map[string]scyllaTaskRow{task.ID: state}, tickets: map[string]FixedAdmissionTicket{id: released}}
	plan := ScyllaMySQLReconciliationPlan{RequiredTextWidths: map[string]int{}}
	if err := evidence.bindRunnerEvidence(&plan); err != nil || plan.NeverLeasedCancellations != 1 || plan.NativeCleanupReceipts != 0 ||
		plan.TerminalRunnerTasks != 1 || plan.RunnerEvents != 0 || plan.ReleasedQueueTickets != 1 {
		t.Fatalf("never-leased history changed: %+v %v", plan, err)
	}
	t.Run("publication race", func(t *testing.T) {
		checkScyllaReverseCancellationHints(t, item, state)
	})
	for name, mutate := range map[string]func(*scyllaTaskRow){
		"started": func(row *scyllaTaskRow) { row.started = 100 },
		"attempt": func(row *scyllaTaskRow) { row.attempt = 1 },
		"expired": func(row *scyllaTaskRow) { row.leaseExpired = true },
		"input":   func(row *scyllaTaskRow) { row.input = []byte("{}") },
		"output":  func(row *scyllaTaskRow) { row.result = []byte(`{"result":"ran"}`) },
		"version": func(row *scyllaTaskRow) { row.version++ },
		"status":  func(row *scyllaTaskRow) { row.status = domain.RunnerTaskFailed },
		"lease":   func(row *scyllaTaskRow) { row.lease = 200 },
	} {
		changed := state
		mutate(&changed)
		evidence.tasks[task.ID] = changed
		if evidence.bindRunnerEvidence(&plan) == nil {
			t.Errorf("accepted altered %s", name)
		}
	}
	script.StartedAttempt = 1
	if _, err := read(); err == nil {
		t.Fatal("accepted a start permit")
	}
	script.StartedAttempt = 0
	run.WorkspaceCleanedAt = node.FinishedAt
	if _, err := read(); err == nil {
		t.Fatal("accepted fabricated cleanup time")
	}
	run.WorkspaceCleanedAt = time.Time{}
	released.OperationID = admissionOperation(id, 1, "different")
	run.Events[2].ID = "admission:run.admission_released:" + released.OperationID.String()
	if _, err := read(); err == nil {
		t.Fatal("accepted unrelated release operation")
	}
}

func checkScyllaReverseCancellationHints(t *testing.T, item scyllaReconciliationRun, state scyllaTaskRow) {
	t.Helper()
	integer := func(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }
	row := func(key string, value []byte) ScyllaMySQLReverseNativeRow {
		return ScyllaMySQLReverseNativeRow{
			Columns: []string{`"task_id"`, `"created_ms"`, `"` + key + `"`},
			Cells:   [][]byte{[]byte(state.id), integer(state.created), value},
		}
	}
	command := runCommand{run: item.run, nativeScript: &item.script}
	rows := map[string][]ScyllaMySQLReverseNativeRow{taskAuthorityTable: {row("cursor", integer(0))}}
	codec := scyllaReverseCodec{runs: map[string]runCommand{state.run: command}, archive: scyllaReverseArchive{byTable: rows}}
	check := func(version int64) error {
		state.version = version
		item.script.Result.TaskVersion = version
		return codec.checkTaskRows(map[string]scyllaTaskRow{state.id: state}, map[string]scyllaReverseScriptSpan{state.id: item.spans[0]})
	}
	for hints := 0; hints < 4; hints++ {
		delete(rows, taskByRunTable)
		delete(rows, taskCatalogTable)
		if hints&1 != 0 {
			rows[taskByRunTable] = []ScyllaMySQLReverseNativeRow{row("run_id", []byte(state.run))}
		}
		if hints&2 != 0 {
			rows[taskCatalogTable] = []ScyllaMySQLReverseNativeRow{row("bucket", integer(int64(taskBucket(state.id))))}
		}
		if err := check(2); err != nil {
			t.Errorf("pre-publication hints %d: %v", hints, err)
		}
		if err := check(3); (err == nil) != (hints == 3) {
			t.Errorf("post-publication hints %d: %v", hints, err)
		}
	}
	rows[taskByRunTable] = []ScyllaMySQLReverseNativeRow{row("run_id", []byte("foreign"))}
	if check(2) == nil {
		t.Fatal("unrelated run index accepted")
	}
	delete(rows, taskByRunTable)
	rows[taskCatalogTable] = []ScyllaMySQLReverseNativeRow{row("bucket", integer(-1))}
	if check(2) == nil {
		t.Fatal("wrong catalog bucket accepted")
	}
	delete(rows, taskCatalogTable)
	state.attempt = 1
	if check(2) == nil {
		t.Fatal("leased task without routing hints accepted")
	}
}
