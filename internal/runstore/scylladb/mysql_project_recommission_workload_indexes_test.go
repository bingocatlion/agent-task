// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestRecommissionWorkloadIndexesExactQueuedAndReleased(t *testing.T) {
	for _, status := range []string{"queued", "succeeded"} {
		t.Run(status, func(t *testing.T) {
			command, delta, baseline := recommissionIndexFixture(t, status)
			_, err := checkRecommissionWorkloadRows(command, delta, baseline)
			if err != nil {
				t.Fatal(err)
			}
			reject := func(label string, change func(*scyllaRecommissionWorkloadRows)) {
				t.Helper()
				_, changed, _ := recommissionIndexFixture(t, status)
				change(&changed)
				if _, err := checkRecommissionWorkloadRows(command, changed, baseline); err == nil {
					t.Fatalf("accepted %s", label)
				}
			}
			reject("new Runner head", func(d *scyllaRecommissionWorkloadRows) { d.headBefore = nil })
			for _, column := range []string{"runner_id", "version", "next_seq", "occupied", "receipt"} {
				reject("changed head "+column, func(d *scyllaRecommissionWorkloadRows) {
					cell := d.headAfter.cell(column)
					cell[len(cell)-1] ^= 1
				})
			}
			for _, table := range []string{runIndexTable, runIndexBucketsTable, fixedAdmissionQueueTable} {
				reject("missing "+table, func(d *scyllaRecommissionWorkloadRows) { d.byTable[table] = d.byTable[table][1:] })
				reject("duplicate "+table, func(d *scyllaRecommissionWorkloadRows) {
					d.byTable[table] = append(d.byTable[table], d.byTable[table][0])
				})
			}
			reject("changed operation chain", func(d *scyllaRecommissionWorkloadRows) {
				rows := d.byTable[fixedAdmissionQueueTable]
				receipt := rows[len(rows)-1].cell("receipt")
				receipt[len(receipt)-3] ^= 1
			})
			reject("foreign command", func(d *scyllaRecommissionWorkloadRows) { d.byTable[runIndexTable][0].cell("command_id")[0] ^= 1 })
			reject("stale fixed-submit entry", func(d *scyllaRecommissionWorkloadRows) {
				row := d.byTable[runIndexTable][0]
				key := runIndexCandidate{partition: reverseRunIndexPartition(row), created: row.number("created_at_ns"), address: command.address}
				key.partition.scope = runIndexFixedSubmitPrefix + command.fixedAdmission.RunnerID
				d.byTable[runIndexTable] = append(d.byTable[runIndexTable], reverseIndexFixtureRow(runIndexTable, key))
			})
			for _, kind := range []int{fixedAdmissionHeldKind, fixedAdmissionPendingKind} {
				reject("live queue entry", func(d *scyllaRecommissionWorkloadRows) {
					row := cloneRecommissionRow(d.byTable[fixedAdmissionQueueTable][0])
					binary.BigEndian.PutUint32(row.cell("kind"), uint32(kind))
					d.byTable[fixedAdmissionQueueTable] = append(d.byTable[fixedAdmissionQueueTable], row)
				})
			}
			if status == "succeeded" {
				command.workspaceCleanup.Receipt.TaskOperation[0] ^= 1
				if _, err := checkRecommissionWorkloadRows(command, delta, baseline); err == nil {
					t.Fatal("accepted a release from another cleanup")
				}
			}
		})
	}
}

func recommissionIndexFixture(t *testing.T, status string) (runCommand, scyllaRecommissionWorkloadRows, *scyllaRecommissionBaseline) {
	t.Helper()
	const runner, project, key = "fixed-runner", "fixture-project", "fixture-workload"
	command := reverseIndexFixtureCommand(t, project, key, time.Date(2026, 12, 1, 1, 2, 3, 4, time.UTC))
	command.key, command.state = key, commandActive
	command.run.Status, command.run.AdmissionState = status, FixedAdmissionQueued
	command.run.ExecutionContext.ExecutionRunnerID, command.run.ExecutionContext.ProjectID = runner, project
	id := command.run.ID
	queued := FixedAdmissionTicket{RunnerID: runner, RunID: id, Sequence: 2, Epoch: 1, Version: 1,
		State: FixedAdmissionQueued, OperationID: admissionOperation(id, 0, "enqueue")}
	command.fixedAdmission = &fixedRunAdmissionEvidence{RunnerID: runner, Queued: &queued}
	chain := []FixedAdmissionTicket{queued}
	baseline, err := newScyllaRecommissionBaseline()
	if err != nil {
		t.Fatal(err)
	}
	delta := scyllaRecommissionWorkloadRows{byTable: make(map[string][]ScyllaMySQLReverseNativeRow)}
	integer := func(n int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(n)) }
	bigint := func(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }
	makeRow := func(kind int, sequence int64, key string, version int64, body any) ScyllaMySQLReverseNativeRow {
		columns := baseline.shapes[fixedAdmissionQueueTable].columns
		cells := map[string][]byte{`"runner_id"`: []byte(runner), `"kind"`: integer(kind), `"sequence"`: bigint(sequence),
			`"run_id"`: []byte(key), `"version"`: bigint(version)}
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			cells[`"receipt"`] = raw
		}
		row := ScyllaMySQLReverseNativeRow{Table: fixedAdmissionQueueTable, Columns: columns}
		for _, name := range columns {
			row.Cells = append(row.Cells, cells[name])
		}
		return row
	}
	head := func(version, sequence, count int64) *ScyllaMySQLReverseNativeRow {
		row := makeRow(fixedAdmissionHeadKind, 0, "", version, fixedAdmissionHeadPayload{Queued: count})
		row.Cells[slices.Index(row.Columns, `"next_seq"`)] = bigint(sequence)
		row.Cells[slices.Index(row.Columns, `"occupied"`)] = integer(0)
		return &row
	}
	delta.headBefore, delta.headAfter = head(3, 1, 0), head(4, 2, 1)
	if err := baseline.capture(executionstorage.ScyllaMySQLNativeRow(*delta.headBefore)); err != nil {
		t.Fatal(err)
	}
	var queue []ScyllaMySQLReverseNativeRow
	if status == "succeeded" {
		held := queued
		held.State, held.Version, held.OperationID = FixedAdmissionHeld, 2, admissionOperation(id, 1, "reserve")
		cleanup := &fixedNativeCleanupEvidence{Held: held, TaskID: "cleanup", Receipt: &fixedNativeCleanupReceipt{TaskOperation: gocql.UUID{1}}}
		cleanup.Receipt.ReleaseOperation = nativeCleanupReleaseOperation(*cleanup, cleanup.Receipt.TaskOperation)
		released := held
		released.State, released.Version, released.OperationID = FixedAdmissionReleased, 3, cleanup.Receipt.ReleaseOperation
		command.fixedAdmission.Held, command.fixedAdmission.Settled = &held, &released
		command.workspaceCleanup, command.run.AdmissionState = cleanup, FixedAdmissionReleased
		delta.headAfter = head(6, 2, 0)
		chain = append(chain, held, released)
	} else {
		queue = append(queue, makeRow(fixedAdmissionFIFO, 2, id, 1, nil))
	}
	current := chain[len(chain)-1]
	queue = append(queue, makeRow(fixedAdmissionTicketKind, 0, id, current.Version, current))
	var previous gocql.UUID
	for _, ticket := range chain {
		body := fixedAdmissionEvidence{Ticket: ticket, PreviousOperationID: previous}
		queue = append(queue, makeRow(fixedAdmissionOperationKind, 0, ticket.OperationID.String(), ticket.Version, body))
		previous = ticket.OperationID
	}
	delta.byTable[fixedAdmissionQueueTable] = queue
	shard, _ := runIndexShard(command.address, runIndexGlobalShards)
	for i, scope := range []string{runIndexProjectPrefix + project, runIndexGlobal, runIndexRecovery, runIndexFixedSubmitPrefix + runner} {
		partition := runIndexPartition{scope: scope, shard: shard, month: 202612}
		if i == 0 || i == 3 {
			partition.shard %= runIndexProjectShards
		}
		entry := runIndexCandidate{partition: partition, created: command.run.CreatedAt.UnixNano(), address: command.address}
		if i != 3 {
			delta.byTable[runIndexTable] = append(delta.byTable[runIndexTable], reverseIndexFixtureRow(runIndexTable, entry))
		}
		bucket := reverseIndexFixtureRow(runIndexBucketsTable, entry)
		if i == 0 {
			// This project marker is shared with the archived history.
			bucket.Columns = baseline.shapes[runIndexBucketsTable].columns
			bucket.Cells = [][]byte{integer(202612), []byte(scope), integer(partition.shard)}
			if err := baseline.capture(executionstorage.ScyllaMySQLNativeRow(bucket)); err != nil {
				t.Fatal(err)
			}
		} else {
			delta.byTable[runIndexBucketsTable] = append(delta.byTable[runIndexBucketsTable], bucket)
		}
	}
	baseline.sealed = true
	return command, delta, baseline
}
