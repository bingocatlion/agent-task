// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestScyllaReverseExactRunIndexes(t *testing.T) {
	const project, runner = "isolated-project", "fixed-runner"
	newRun := reverseIndexFixtureCommand(t, project, "new-run", time.Date(2026, 12, 15, 1, 2, 3, 123456789, time.UTC))
	newRun.fixedAdmission = &fixedRunAdmissionEvidence{RunnerID: runner, Queued: &FixedAdmissionTicket{}, Settled: &FixedAdmissionTicket{}}
	original := reverseIndexFixtureCommand(t, project, "imported-run", time.Date(2026, 10, 15, 1, 2, 3, 0, time.UTC))
	newShard, _ := runIndexShard(newRun.address, runIndexGlobalShards)
	originalShard, _ := runIndexShard(original.address, runIndexGlobalShards)
	recovery := runIndexCandidate{runIndexPartition{scope: runIndexRecovery, shard: newShard, month: 202612}, newRun.run.CreatedAt.UnixNano(), newRun.address}
	submission := recovery
	submission.partition.scope, submission.partition.shard = runIndexFixedSubmitPrefix+runner, newShard%runIndexProjectShards
	rows := []runIndexCandidate{
		{runIndexPartition{scope: runIndexProjectPrefix + project, shard: originalShard % runIndexProjectShards, month: 202610}, original.run.CreatedAt.UnixNano(), original.address},
		{runIndexPartition{scope: runIndexGlobal, shard: originalShard, month: 202610}, original.run.CreatedAt.UnixNano(), original.address},
		{runIndexPartition{scope: runIndexProjectPrefix + project, shard: newShard % runIndexProjectShards, month: 202612}, newRun.run.CreatedAt.UnixNano(), newRun.address},
		{runIndexPartition{scope: runIndexGlobal, shard: newShard, month: 202612}, newRun.run.CreatedAt.UnixNano(), newRun.address},
		recovery,
	}
	archive := scyllaReverseArchive{byTable: make(map[string][]ScyllaMySQLReverseNativeRow)}
	for _, row := range rows {
		archive.byTable[runIndexTable] = append(archive.byTable[runIndexTable], reverseIndexFixtureRow(runIndexTable, row))
		archive.byTable[runIndexBucketsTable] = append(archive.byTable[runIndexBucketsTable], reverseIndexFixtureRow(runIndexBucketsTable, row))
	}
	archive.byTable[runIndexBucketsTable] = append(archive.byTable[runIndexBucketsTable], reverseIndexFixtureRow(runIndexBucketsTable, submission))
	for _, test := range []struct {
		name, want string
		mutate     func(map[string][]ScyllaMySQLReverseNativeRow)
	}{
		{name: "normal pruning retains the fixed-submit bucket and recovery row"},
		{name: "exact retained fixed-submit row", mutate: func(tables map[string][]ScyllaMySQLReverseNativeRow) {
			tables[runIndexTable] = append(tables[runIndexTable], reverseIndexFixtureRow(runIndexTable, submission))
		}},
		{name: "unrelated Runner cannot own a fixed-submit projection", want: "mismatched native Run index row", mutate: func(tables map[string][]ScyllaMySQLReverseNativeRow) {
			foreign := submission
			foreign.partition.scope = runIndexFixedSubmitPrefix + "foreign-runner"
			tables[runIndexTable] = append(tables[runIndexTable], reverseIndexFixtureRow(runIndexTable, foreign))
		}},
		{name: "a second creation timestamp for the same match is detached", want: "mismatched native Run index row", mutate: func(tables map[string][]ScyllaMySQLReverseNativeRow) {
			extra := recovery
			extra.created++
			tables[runIndexTable] = append(tables[runIndexTable], reverseIndexFixtureRow(runIndexTable, extra))
		}},
		{name: "wrong command at a valid coordinate", want: "mismatched native Run index row", mutate: func(tables map[string][]ScyllaMySQLReverseNativeRow) {
			other := recovery
			other.address = original.address
			tables[runIndexTable][len(rows)-1] = reverseIndexFixtureRow(runIndexTable, other)
		}},
		{name: "wrong shard at a valid coordinate", want: "mismatched native Run index row", mutate: func(tables map[string][]ScyllaMySQLReverseNativeRow) {
			other := recovery
			other.partition.shard = (other.partition.shard + 1) % runIndexGlobalShards
			tables[runIndexTable][len(rows)-1] = reverseIndexFixtureRow(runIndexTable, other)
		}},
		{name: "missing recovery history", want: "missing a required native Run index row", mutate: func(tables map[string][]ScyllaMySQLReverseNativeRow) {
			tables[runIndexTable] = tables[runIndexTable][:len(rows)-1]
		}},
		{name: "detached bucket", want: "mismatched native Run index bucket", mutate: func(tables map[string][]ScyllaMySQLReverseNativeRow) {
			other := submission
			other.partition.month--
			tables[runIndexBucketsTable] = append(tables[runIndexBucketsTable], reverseIndexFixtureRow(runIndexBucketsTable, other))
		}},
		{name: "missing fixed-submit bucket", want: "missing a required native Run index bucket", mutate: func(tables map[string][]ScyllaMySQLReverseNativeRow) {
			tables[runIndexBucketsTable] = tables[runIndexBucketsTable][:len(rows)]
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			proof := reverseRunIndexes{rows: make(map[runIndexCandidate]bool), buckets: make(map[runIndexPartition]bool)}
			if err := proof.expect(original, true); err != nil {
				t.Fatal(err)
			}
			if err := proof.expect(newRun, false); err != nil {
				t.Fatal(err)
			}
			tables := map[string][]ScyllaMySQLReverseNativeRow{runIndexTable: slices.Clone(archive.byTable[runIndexTable]),
				runIndexBucketsTable: slices.Clone(archive.byTable[runIndexBucketsTable])}
			if test.mutate != nil {
				test.mutate(tables)
			}
			err := proof.verify(scyllaReverseArchive{byTable: tables})
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
}

func reverseIndexFixtureCommand(t *testing.T, project, key string, created time.Time) runCommand {
	t.Helper()
	id, err := RunIDForDispatch(project, key)
	if err != nil {
		t.Fatal(err)
	}
	return runCommand{address: strings.TrimPrefix(id, runIDPrefix), projectID: project,
		run: domain.Run{ID: id, Status: "succeeded", CreatedAt: created}}
}

func reverseIndexFixtureRow(table string, key runIndexCandidate) ScyllaMySQLReverseNativeRow {
	row := ScyllaMySQLReverseNativeRow{Table: table, Columns: []string{`"scope"`, `"shard"`, `"month"`}, Cells: [][]byte{
		[]byte(key.partition.scope), binary.BigEndian.AppendUint32(nil, uint32(key.partition.shard)), binary.BigEndian.AppendUint32(nil, uint32(key.partition.month)),
	}}
	if table == runIndexTable {
		row.Columns = append(row.Columns, `"created_at_ns"`, `"command_id"`)
		row.Cells = append(row.Cells, binary.BigEndian.AppendUint64(nil, uint64(key.created)), []byte(key.address))
	}
	return row
}
