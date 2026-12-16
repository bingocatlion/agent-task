// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestScyllaReverseCheckpointBodies(t *testing.T) {
	const run = "retained"
	data := bytes.Repeat([]byte{0xff, 0, 1, 2}, checkpointArchiveChunkBytes*checkpointArchiveChunksPerBucket/4+1)
	id := gocql.TimeUUID()
	archive := NativeWorkspaceCheckpointArchive{ID: id, Size: int64(len(data)), SHA256: artifactDigest(data)}
	integer := func(i int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(i)) }
	row := func(bucket, index int, body []byte, digest string) ScyllaMySQLReverseNativeRow {
		return ScyllaMySQLReverseNativeRow{Table: checkpointArchiveChunkTable,
			Columns: []string{`"archive_id"`, `"bucket"`, `"chunk_index"`, `"data"`, `"run_id"`, `"sha256"`},
			Cells:   [][]byte{id[:], integer(bucket), integer(index), body, []byte(run), []byte(digest)}}
	}
	rows := []ScyllaMySQLReverseNativeRow{row(checkpointMarkerBucket, 0, checkpointArchiveMarker(archive, checkpointComplete), archive.SHA256)}
	for i := checkpointArchiveChunksPerBucket; i >= 0; i-- {
		chunk := data[i*checkpointArchiveChunkBytes : min(len(data), (i+1)*checkpointArchiveChunkBytes)]
		rows = append(rows, row(i/checkpointArchiveChunksPerBucket, i, chunk, artifactDigest(chunk)))
	}
	verify := func(input []ScyllaMySQLReverseNativeRow) error {
		return verifyReverseCheckpointBodies(map[gocql.UUID]*reverseCheckpointBody{id: {runID: run, archive: archive, chunks: make([][]byte, len(rows)-1)}}, input)
	}
	if err := verify(rows); err != nil {
		t.Fatal(err)
	}
	if verify(rows[1:]) == nil || verify(rows[:len(rows)-1]) == nil || verify(append(slices.Clone(rows), rows[1])) == nil || verify(append(slices.Clone(rows), rows[0])) == nil || verifyReverseCheckpointBodies(nil, rows) == nil {
		t.Fatal("accepted missing, duplicate or unbound checkpoint cells")
	}
	for name, change := range map[string]func(marker, last [][]byte){
		"active":          func(m, c [][]byte) { m[3][0] = checkpointStaging },
		"aborted":         func(m, c [][]byte) { m[3][0] = checkpointAborted },
		"wrong size":      func(m, c [][]byte) { m[3][8]++ },
		"wrong run":       func(m, c [][]byte) { c[4] = []byte("foreign") },
		"wrong archive":   func(m, c [][]byte) { c[0][0]++ },
		"wrong bucket":    func(m, c [][]byte) { c[1] = integer(0) },
		"extra index":     func(m, c [][]byte) { c[2] = integer(len(rows)) },
		"rewritten chunk": func(m, c [][]byte) { c[3][0]++; c[5] = []byte(artifactDigest(c[3])) },
		"truncated":       func(m, c [][]byte) { c[3] = c[3][:1]; c[5] = []byte(artifactDigest(c[3])) },
		"wrong digest":    func(m, c [][]byte) { c[5][0]++ },
	} {
		t.Run(name, func(t *testing.T) {
			altered := slices.Clone(rows)
			altered[0], altered[1] = cloneRecommissionRow(rows[0]), cloneRecommissionRow(rows[1])
			change(altered[0].Cells, altered[1].Cells)
			if verify(altered) == nil {
				t.Fatal("changed checkpoint accepted")
			}
		})
	}
}

func TestScyllaReverseCheckpointOfflineOnly(t *testing.T) {
	if scyllaReverseSupportedTable(checkpointArchiveChunkTable) {
		t.Fatal("checkpoint cells may not authorize recommission")
	}
	for _, plan := range []ScyllaMySQLReconciliationPlan{{RejectedCheckpoints: 1}, {CurrentCheckpoints: 1}} {
		plan.setReconciliationBlockers()
		if !slices.Contains(plan.BlockedBy, "workspace-checkpoint-materialization") {
			t.Fatal("missing checkpoint blocker")
		}
		if _, err := projectScyllaMySQLRunnerHistory(plan, scyllaReconciliationEvidence{}); !errors.Is(err, errReverseCheckpointMaterialization) {
			t.Fatalf("partial history allowed: %v", err)
		}
	}
}

func checkRetainedCheckpointArchive(t *testing.T, f fixedNativeScriptFixture, keyspace string, current bool) {
	t.Helper()
	tables, err := reverseSourceTables()
	if err != nil {
		t.Fatal(err)
	}
	a := scyllaReverseArchive{byTable: map[string][]ScyllaMySQLReverseNativeRow{}}
	for _, table := range tables {
		switch table.name {
		case projectTable, accountsTable, runCommandTable, checkpointArchiveChunkTable:
		default:
			continue
		}
		keys, values, err := reverseSourceColumns(table)
		if err != nil {
			t.Fatal(err)
		}
		columns := append(keys, values...)
		query := "SELECT " + strings.Join(columns, ",") + " FROM " + qualifiedTable(keyspace, table.name)
		iter := f.first.runs.query(f.ctx, query).Consistency(gocql.LocalQuorum).Iter()
		cells := make([]reverseSourceCell, len(columns))
		dest := make([]any, len(cells))
		for i := range cells {
			dest[i] = &cells[i]
		}
		for iter.Scan(dest...) {
			if err := a.capture(table.name, columns, cells); err != nil {
				t.Fatal(errors.Join(err, iter.Close()))
			}
		}
		if err := iter.Close(); err != nil {
			t.Fatal(err)
		}
	}
	inventory, err := a.verifyCheckpoints(coordinatorProject)
	want := 0
	if current {
		want = 1
	}
	if err != nil || inventory.current != want || inventory.rejected != 1 || len(inventory.runs) != 1 {
		t.Fatalf("sealed checkpoint history lost: %+v %v", inventory, err)
	}
	cmd, err := readReverseCheckpointCommand(coordinatorProject, a.byTable[runCommandTable][0])
	if err != nil {
		t.Fatal(err)
	}
	runner, found := f.first.runners.Runner(coordinatorRunner)
	if !found {
		t.Fatal("missing original Runner")
	}
	evidence := scyllaReconciliationEvidence{
		checkpoints: inventory,
		runners:     map[string]domain.Runner{runner.ID: runner},
		runs:        map[string]scyllaReconciliationRun{cmd.run.ID: {run: cmd.run, script: *cmd.nativeScript, approval: cmd.nativeApproval}},
	}
	projected, err := evidence.checkpointRows()
	if err != nil {
		t.Fatal(err)
	}
	var pointers, history, chunks int
	for _, row := range projected {
		value := func(name string) any { return row.Values[slices.Index(row.Columns, name)] }
		switch row.Table {
		case executionstorage.ScyllaCheckpointHistory:
			history++
			if value("runner_owner_id") != f.owner || value("responsible_user_id") != f.actor || value("decision_user_id") != f.actor || value("generation") != value("node_attempt") {
				t.Fatal("lost archived attempt authorization")
			}
		case executionstorage.ScyllaCheckpointChunks:
			chunks++
			body := value("chunk_data").([]byte)
			if value("sha256") != artifactDigest(body) {
				t.Fatal("changed typed checkpoint bytes")
			}
		case executionstorage.ScyllaCheckpointCurrent:
			pointers++
			if !current || value("node_attempt") != int64(2) || value("checkpoint_id") != cmd.nativeCheckpoint.ID.String() {
				t.Fatal("rejected checkpoint promoted to current")
			}
		}
	}
	if pointers != want || history != want+1 || chunks != history {
		t.Fatalf("typed checkpoint projection lost an attempt: %d/%d/%d", pointers, history, chunks)
	}
	for _, bad := range []struct {
		table, column string
		data          []byte
	}{
		{accountsTable, "account_state", []byte("disabled")},
		{accountsTable, "profile", []byte("{}")},
		{accountsTable, "canonical_login", []byte("other")},
		{projectTable, "members", []byte("[]")},
		{projectTable, "archived_at", binary.BigEndian.AppendUint64(nil, 1)},
		{runCommandTable, "native_checkpoint_until_ms", binary.BigEndian.AppendUint64(nil, 1)},
		{runCommandTable, "native_script", []byte("{}")},
		{checkpointArchiveChunkTable, "data", []byte("changed")},
	} {
		row := a.byTable[bad.table][0]
		i := slices.Index(row.Columns, `"`+bad.column+`"`)
		if i < 0 {
			t.Fatalf("missing %s", bad.column)
		}
		old := row.Cells[i]
		row.Cells[i] = bad.data
		if _, err := a.verifyCheckpoints(coordinatorProject); err == nil {
			t.Fatalf("accepted altered %s", bad.column)
		}
		row.Cells[i] = old
	}
}
