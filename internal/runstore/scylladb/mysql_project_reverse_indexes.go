// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import "errors"

// Index rows bind to a specific command and time. Bucket rows can be shared
// by any number of exact commands. A fixed-submit row can be pruned while
// its bucket remains present for that exact Runner, shard and month.
type reverseRunIndexes struct {
	rows    map[runIndexCandidate]bool // true means the producer never prunes the row
	buckets map[runIndexPartition]bool
}

func (indexes reverseRunIndexes) expect(command runCommand, historical bool) error {
	created, dated := runCreatedAtNS(command.run)
	shard, valid := runIndexShard(command.address, runIndexGlobalShards)
	if !dated || !valid {
		return errors.New("ScyllaDB reverse history has invalid native Run index coordinates")
	}
	month := runIndexMonth(created)
	projectShard := shard % runIndexProjectShards
	indexes.add(command.address, created, runIndexPartition{scope: runIndexProjectPrefix + command.projectID, shard: projectShard, month: month}, true)
	indexes.add(command.address, created, runIndexPartition{scope: runIndexGlobal, shard: shard, month: month}, true)
	if historical {
		// The forward importer staged the original Run in a terminal state.
		return nil
	}
	admission := command.fixedAdmission
	if admission == nil || admission.Auto != nil || admission.RunnerID == "" || admission.Queued == nil || admission.Settled == nil {
		return errors.New("ScyllaDB reverse history cannot bind native Run indexes to an exact Runner admission")
	}
	// Native fixed submission stages both hints before publishing the queued
	// command. Terminal mutations leave recovery hints in place. Only the
	// fixed-submit row is removed by the normal attach path.
	indexes.add(command.address, created, runIndexPartition{scope: runIndexRecovery, shard: shard, month: month}, true)
	indexes.add(command.address, created, runIndexPartition{scope: runIndexFixedSubmitPrefix + admission.RunnerID, shard: projectShard, month: month}, false)
	return nil
}

func (indexes reverseRunIndexes) add(address string, created int64, partition runIndexPartition, required bool) {
	indexes.rows[runIndexCandidate{partition: partition, created: created, address: address}] = required
	indexes.buckets[partition] = true
}

func (indexes reverseRunIndexes) verify(archive scyllaReverseArchive) error {
	for _, row := range archive.byTable[runIndexTable] {
		key := runIndexCandidate{partition: reverseRunIndexPartition(row), created: row.number("created_at_ns"), address: row.text("command_id")}
		if _, found := indexes.rows[key]; !found {
			return errors.New("ScyllaDB reverse history has a detached or mismatched native Run index row")
		}
		delete(indexes.rows, key)
	}
	for _, required := range indexes.rows {
		if required {
			return errors.New("ScyllaDB reverse history is missing a required native Run index row")
		}
	}
	for _, row := range archive.byTable[runIndexBucketsTable] {
		partition := reverseRunIndexPartition(row)
		if !indexes.buckets[partition] {
			return errors.New("ScyllaDB reverse history has a detached or mismatched native Run index bucket")
		}
		delete(indexes.buckets, partition)
	}
	if len(indexes.buckets) != 0 {
		return errors.New("ScyllaDB reverse history is missing a required native Run index bucket")
	}
	return nil
}

func reverseRunIndexPartition(row ScyllaMySQLReverseNativeRow) runIndexPartition {
	return runIndexPartition{scope: row.text("scope"), shard: int(row.number("shard")), month: int(row.number("month"))}
}
