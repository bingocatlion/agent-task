// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestCutoverFamilyProjectsExactCleanupTask(t *testing.T) {
	when := time.Date(2026, 10, 1, 2, 3, 4, 0, time.UTC)
	held := FixedAdmissionTicket{RunID: scyllaFamilyRootFixture(t).ID, RunnerID: "family-runner", State: FixedAdmissionHeld, Epoch: 1, Sequence: 5, Version: 2}
	cleanup := runFamilyCleanup{Held: held, Identity: strings.Repeat("a", 64), Generation: 1, PreparedMS: when.UnixMilli()}
	operation := newFixedRunTestOp(t)
	cleanup.Receipt = &fixedNativeCleanupReceipt{TaskVersion: 4, TaskOperation: operation, CompletedMS: when.Add(time.Second).UnixMilli(), WorkspaceCleanupWitness: strings.Repeat("b", 64)}
	cleanup.Receipt.ReleaseOperation = cleanup.releaseOperation()
	task := cleanup.task()
	input, err := encodeTaskInput(task)
	if err != nil {
		t.Fatal(err)
	}
	exit := 0
	result, err := json.Marshal(scyllaTaskResult{ExitCode: &exit, Outputs: &domain.RunnerTaskOutputs{
		WorkspaceIdentity: cleanup.Identity, WorkspaceCleanupWitness: cleanup.Receipt.WorkspaceCleanupWitness,
	}})
	if err != nil {
		t.Fatal(err)
	}
	long := func(value int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(value)) }
	integer := func(value int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(value)) }
	columns := []string{`"task_id"`, `"cursor"`, `"runner_id"`, `"run_id"`, `"provider"`, `"task_status"`, `"attempt"`, `"max_attempts"`, `"lease_expired"`, `"lease_until_ms"`,
		`"created_ms"`, `"updated_ms"`, `"started_ms"`, `"completed_ms"`, `"task_version"`, `"operation_id"`, `"event_cursor"`, `"input_payload"`, `"result_payload"`, `"event_payload"`}
	authority := ScyllaMySQLReverseNativeRow{Columns: columns, Cells: [][]byte{[]byte(task.ID), long(0), []byte(task.RunnerID), []byte(task.RunID), []byte(task.Provider), []byte(domain.RunnerTaskSuccess),
		integer(1), integer(task.MaxAttempts), {0}, long(0), long(when.UnixMilli()), long(cleanup.Receipt.CompletedMS), long(when.UnixMilli()), long(cleanup.Receipt.CompletedMS),
		long(int64(cleanup.Receipt.TaskVersion)), operation[:], long(3), input, result, nil}}
	event, err := json.Marshal(domain.RunnerTaskEvent{Seq: 3, Type: "system", Data: "workspace cleared", Ts: when.Add(789 * time.Nanosecond)})
	if err != nil {
		t.Fatal(err)
	}
	marker := ScyllaMySQLReverseNativeRow{Columns: columns, Cells: make([][]byte, len(columns))}
	marker.Cells[0], marker.Cells[1] = []byte(task.ID), long(-3)
	eventRow := ScyllaMySQLReverseNativeRow{Columns: columns, Cells: make([][]byte, len(columns))}
	eventRow.Cells[0], eventRow.Cells[1], eventRow.Cells[len(columns)-1] = []byte(task.ID), long(3), event
	partition := []ScyllaMySQLReverseNativeRow{marker, authority, eventRow}
	rows, err := projectCutoverFamilyCleanupTask(cleanup, partition)
	if err != nil || len(rows) != 2 || rows[0].Table != "runner_tasks" || rows[1].Table != "runner_task_events" {
		t.Fatalf("exact terminal cleanup and event should be projected: %v", err)
	}
	wrong := cleanup
	proof := *cleanup.Receipt
	proof.WorkspaceCleanupWitness = strings.Repeat("c", 64)
	wrong.Receipt = &proof
	if _, err := projectCutoverFamilyCleanupTask(wrong, partition); !errors.Is(err, errCutoverFamilyCleanup) {
		t.Fatalf("workspace witness drift accepted: %v", err)
	}
	if _, err := projectCutoverFamilyCleanupTask(cleanup, partition[1:]); !errors.Is(err, errCutoverFamilyCleanup) {
		t.Fatalf("event without an idempotency marker accepted: %v", err)
	}
}
