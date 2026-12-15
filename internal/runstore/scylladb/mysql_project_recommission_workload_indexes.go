// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"

	"github.com/gocql/gocql"
)

// Check the complete captured delta, then bind the counters and current
// ticket to SERIAL reads of the same Runner partition.
func (target *mySQLScyllaTarget) validateRecommissionWorkloadIndexes(ctx context.Context, command runCommand,
	delta scyllaRecommissionWorkloadRows, baseline *scyllaRecommissionBaseline,
) error {
	expected, err := checkRecommissionWorkloadRows(command, delta, baseline)
	if err != nil {
		return err
	}
	queue := FixedAdmissionQueue{session: target.admin, table: qualifiedTable(target.candidate.Administrator.Keyspace, fixedAdmissionQueueTable)}
	_, ticket := command.fixedAdmission.last()
	head, err := queue.readHead(ctx, ticket.RunnerID)
	if err != nil {
		return err
	}
	current, found, err := queue.ReadTicket(ctx, ticket.RunnerID, ticket.RunID)
	if err != nil {
		return err
	}
	if head != expected || !found || current != ticket {
		return errors.New("ScyllaDB recommissioned workload differs from its serial Runner counters or ticket")
	}
	return nil
}

func checkRecommissionWorkloadRows(command runCommand, delta scyllaRecommissionWorkloadRows,
	baseline *scyllaRecommissionBaseline,
) (fixedAdmissionHead, error) {
	var zero fixedAdmissionHead
	admission := command.fixedAdmission
	id, err := command.publicRunID()
	if baseline == nil || !baseline.sealed || command.state != commandActive || command.mySQLOrigin != nil ||
		err != nil || id != command.run.ID || command.run.ExecutionContext.ProjectID != command.projectID ||
		admission == nil || admission.Auto != nil || admission.Queued == nil ||
		admission.RunnerID != command.run.ExecutionContext.ExecutionRunnerID || !validFixedAdmissionScope(admission.RunnerID, id) ||
		delta.headBefore == nil || delta.headAfter == nil {
		return zero, errors.New("ScyllaDB recommissioned workload requires an archived fixed Runner and one attached native Run")
	}
	before, after := *delta.headBefore, *delta.headAfter
	key, err := baseline.coordinate(fixedAdmissionQueueTable, before.Columns, recommissionCells(before))
	if err != nil || !sameRecommissionCells(baseline.rows[key], before) {
		return zero, errors.New("ScyllaDB recommissioned workload has no matching sealed Runner head")
	}
	runner := admission.RunnerID
	for _, row := range []ScyllaMySQLReverseNativeRow{before, after} {
		if row.Table != fixedAdmissionQueueTable || row.text("runner_id") != runner || row.number("kind") != fixedAdmissionHeadKind ||
			row.number("sequence") != 0 || row.text("run_id") != "" || row.number("occupied") != 0 {
			return zero, errFixedAdmissionCorrupt
		}
	}
	version, seq := before.number("version"), before.number("next_seq")
	if seq <= 0 || version < seq || seq == math.MaxInt64 || !matchesRecommissionReceipt(before, fixedAdmissionHeadPayload{}) {
		return zero, errFixedAdmissionCorrupt
	}
	queued := FixedAdmissionTicket{RunnerID: runner, RunID: id, Sequence: seq + 1, Epoch: 1, Version: 1,
		State: FixedAdmissionQueued, OperationID: admissionOperation(id, 0, "enqueue")}
	if *admission.Queued != queued {
		return zero, ErrFixedRunAdmissionConflict
	}
	chain := []FixedAdmissionTicket{queued}
	remaining := int64(1)
	switch command.run.Status {
	case "queued":
		if command.run.AdmissionState != FixedAdmissionQueued || admission.Held != nil || admission.Settled != nil || command.workspaceCleanup != nil {
			return zero, ErrFixedRunAdmissionConflict
		}
	case "succeeded":
		held := queued
		held.State, held.Version, held.OperationID = FixedAdmissionHeld, 2, admissionOperation(id, queued.Epoch, "reserve")
		cleanup := command.workspaceCleanup
		if command.run.AdmissionState != FixedAdmissionReleased || admission.Held == nil || *admission.Held != held ||
			cleanup == nil || cleanup.Held != held || cleanup.Receipt == nil || admission.Settled == nil ||
			!cleanup.authorizesReleased(*admission.Settled) ||
			cleanup.Receipt.ReleaseOperation != nativeCleanupReleaseOperation(*cleanup, cleanup.Receipt.TaskOperation) {
			return zero, ErrFixedRunAdmissionConflict
		}
		chain = append(chain, held, *admission.Settled)
		remaining = 0
	default:
		return zero, ErrFixedRunAdmissionConflict
	}
	if version > math.MaxInt64-int64(len(chain)) || after.number("version") != version+int64(len(chain)) ||
		after.number("next_seq") != queued.Sequence || !matchesRecommissionReceipt(after, fixedAdmissionHeadPayload{Queued: remaining}) {
		return zero, errFixedAdmissionCorrupt
	}
	if err := checkRecommissionQueueRows(delta.byTable[fixedAdmissionQueueTable], chain); err != nil {
		return zero, err
	}
	if err := checkRecommissionRunIndexes(command, delta, baseline); err != nil {
		return zero, err
	}
	return fixedAdmissionHead{version: after.number("version"), sequence: queued.Sequence, queued: remaining}, nil
}

func matchesRecommissionReceipt(row ScyllaMySQLReverseNativeRow, want any) bool {
	raw, err := json.Marshal(want)
	return err == nil && bytes.Equal(row.cell("receipt"), raw)
}

func checkRecommissionQueueRows(rows []ScyllaMySQLReverseNativeRow, chain []FixedAdmissionTicket) error {
	last := chain[len(chain)-1]
	needFIFO, needTicket := last.State == FixedAdmissionQueued, true
	operations := make(map[string]fixedAdmissionEvidence, len(chain))
	var previous gocql.UUID
	for _, ticket := range chain {
		operations[ticket.OperationID.String()] = fixedAdmissionEvidence{Ticket: ticket, PreviousOperationID: previous}
		previous = ticket.OperationID
	}
	for _, row := range rows {
		if row.Table != fixedAdmissionQueueTable || row.text("runner_id") != last.RunnerID ||
			row.cell("next_seq") != nil || row.cell("occupied") != nil {
			return errFixedAdmissionCorrupt
		}
		id, seq, version := row.text("run_id"), row.number("sequence"), row.number("version")
		switch row.number("kind") {
		case fixedAdmissionFIFO:
			fifo := fixedAdmissionFIFORow{runID: id, sequence: seq, version: version}
			if !needFIFO || !fifo.matches(last) || row.cell("receipt") != nil {
				return errFixedAdmissionCorrupt
			}
			needFIFO = false
		case fixedAdmissionTicketKind:
			if !needTicket || seq != 0 || id != last.RunID || version != last.Version || !matchesRecommissionReceipt(row, last) {
				return errFixedAdmissionCorrupt
			}
			needTicket = false
		case fixedAdmissionOperationKind:
			want, ok := operations[id]
			if !ok || seq != 0 || version != want.Ticket.Version || !matchesRecommissionReceipt(row, want) {
				return errFixedAdmissionCorrupt
			}
			delete(operations, id)
		default:
			return errFixedAdmissionCorrupt
		}
	}
	if needFIFO || needTicket || len(operations) != 0 {
		return errFixedAdmissionCorrupt
	}
	return nil
}

func checkRecommissionRunIndexes(command runCommand, delta scyllaRecommissionWorkloadRows, baseline *scyllaRecommissionBaseline) error {
	indexes := reverseRunIndexes{rows: make(map[runIndexCandidate]bool), buckets: make(map[runIndexPartition]bool)}
	// Project and global rows are common to every Run. Submission also
	// stages a durable recovery row and a fixed-submit bucket. Attachment
	// must already have pruned the fixed-submit row in both accepted states.
	if err := indexes.expect(command, true); err != nil {
		return err
	}
	ns, _ := runCreatedAtNS(command.run)
	shard, _ := runIndexShard(command.address, runIndexGlobalShards)
	month := runIndexMonth(ns)
	indexes.add(command.address, ns, runIndexPartition{scope: runIndexRecovery, shard: shard, month: month}, true)
	indexes.buckets[runIndexPartition{scope: runIndexFixedSubmitPrefix + command.fixedAdmission.RunnerID,
		shard: shard % runIndexProjectShards, month: month}] = true
	// The outer scan already proved that every preexisting marker survives
	// unchanged. Only missing partitions can have a new bucket row.
	for _, row := range baseline.rows {
		if row.Table == runIndexBucketsTable {
			delete(indexes.buckets, reverseRunIndexPartition(row))
		}
	}
	return indexes.verify(scyllaReverseArchive{byTable: delta.byTable})
}
