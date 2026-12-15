// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestScyllaRecommissionBaseline(t *testing.T) {
	const keyspace = "recommission_fixture"
	b, err := newScyllaRecommissionBaseline()
	if err != nil {
		t.Fatal(err)
	}
	columns := b.shapes[projectTable].columns
	project := ScyllaMySQLReverseNativeRow{Table: projectTable, Columns: columns, Cells: make([][]byte, len(columns))}
	for name, data := range map[string][]byte{
		"project_id": []byte("one"), "settings": []byte(`{"id":"one","name":"before"}`),
		"roster_version": binary.BigEndian.AppendUint64(nil, 1), "project_version": binary.BigEndian.AppendUint64(nil, 3),
		"operation_id": bytes.Repeat([]byte{1}, 16), "updated_at": binary.BigEndian.AppendUint64(nil, 10),
	} {
		project.Cells[slices.Index(columns, `"`+name+`"`)] = data
	}
	before := "before"
	image, err := buildScyllaRestoreProjectImage(project, "one", &before, "after", strings.Repeat("a", 64), 11)
	if err != nil {
		t.Fatal(err)
	}
	// A primary-key-only table interleaves partition and clustering keys
	// alphabetically. The handoff row includes a present, zero-length value.
	marker := ScyllaMySQLReverseNativeRow{Table: runIndexBucketsTable, Columns: []string{`"month"`, `"scope"`, `"shard"`},
		Cells: [][]byte{binary.BigEndian.AppendUint32(nil, 202601), []byte("global"), binary.BigEndian.AppendUint32(nil, 2)}}
	other := cloneRecommissionRow(marker)
	other.Cells[1] = []byte("recovery")
	handoff := ScyllaMySQLReverseNativeRow{Table: mySQLHandoffTable, Columns: []string{`"scope"`, `"receipt"`},
		Cells: [][]byte{[]byte(mySQLHandoffScope), {}}}
	archived := []ScyllaMySQLReverseNativeRow{project, marker, other, handoff}
	for _, row := range archived {
		if err := b.capture(executionstorage.ScyllaMySQLNativeRow(row)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.scan().match(marker.Table, marker.Columns, recommissionCells(marker)); err == nil {
		t.Fatal("an unverified archive was readable")
	}
	for _, bad := range []ScyllaMySQLReverseNativeRow{
		{Table: mySQLHandoffTable, Columns: handoff.Columns, Cells: [][]byte{[]byte(mySQLHandoffScope), []byte("changed")}},
		{Table: mySQLHandoffTable, Columns: handoff.Columns, Cells: [][]byte{[]byte(mySQLReverseSourceScope), []byte("seal")}},
		{Table: mySQLHandoffTable, Columns: handoff.Columns, Cells: [][]byte{[]byte(mySQLReverseReturnScope), []byte("return")}},
		{Table: runIndexBucketsTable, Columns: []string{`"scope"`, `"month"`, `"shard"`}, Cells: marker.Cells},
		{Table: runIndexBucketsTable, Columns: marker.Columns, Cells: [][]byte{nil, []byte("extra"), {1}}},
		{Table: scyllaProjectRecommissionTable, Columns: handoff.Columns, Cells: handoff.Cells},
	} {
		if err := b.capture(executionstorage.ScyllaMySQLNativeRow(bad)); err == nil {
			t.Fatalf("invalid or duplicate %s coordinate accepted", bad.Table)
		}
	}

	// Reproduce the original streaming snapshot independently of the
	// baseline's coordinate map, with no post-restore rows in the digest.
	ids := make(map[string]gocql.UUID)
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	header, err := reverseSourceSnapshotHeaderForFormat(keyspace, 26, executionstorage.ScyllaMySQLReverseNativeIssueFormat)
	if err != nil {
		t.Fatal(err)
	}
	if err := encoder.Encode(header); err != nil {
		t.Fatal(err)
	}
	for i, table := range b.tables {
		ids[table.name] = gocql.UUID{byte(i + 1)}
		var rows [][sha256.Size]byte
		for _, row := range archived {
			if row.Table == table.name {
				rows = append(rows, reverseSourceRowDigest(recommissionCells(row)))
			}
		}
		slices.SortFunc(rows, func(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) })
		if err := encoder.Encode(reverseSourceSnapshotTable(26, table, ids[table.name], rows)); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := hex.EncodeToString(hash.Sum(nil))
	replaced := maps.Clone(ids)
	replaced[engineInstanceTable] = gocql.UUID{255}
	if err := b.seal(keyspace, replaced, snapshot, image); err == nil {
		t.Fatal("replacement of an empty native table escaped detection")
	}
	if err := b.seal(keyspace, ids, strings.Repeat("0", 64), image); err == nil {
		t.Fatal("accepted a different source digest")
	}
	if err := b.seal(keyspace, ids, snapshot, image); err != nil {
		t.Fatal(err)
	}
	if err := b.capture(executionstorage.ScyllaMySQLNativeRow(marker)); err == nil {
		t.Fatal("sealed baseline accepted further input")
	}
	if _, err := b.scan().match(project.Table, project.Columns, recommissionCells(project)); err == nil {
		t.Fatal("accepted rollback to the archived project")
	}
	changed := cloneRecommissionRow(handoff)
	changed.Cells[1] = nil
	if _, err := b.scan().match(changed.Table, changed.Columns, recommissionCells(changed)); err == nil {
		t.Fatal("collapsed present empty and null native values")
	}
	scan := b.scan()
	added := cloneRecommissionRow(marker)
	added.Cells[1] = []byte("new")
	if known, err := scan.match(added.Table, added.Columns, recommissionCells(added)); err != nil || known {
		t.Fatalf("new coordinate did not require independent verification: %v", err)
	}
	for _, row := range []ScyllaMySQLReverseNativeRow{handoff, image.new, marker} {
		if known, err := scan.match(row.Table, row.Columns, recommissionCells(row)); err != nil || !known {
			t.Fatalf("missing expected %s row: %v", row.Table, err)
		}
	}
	if err := scan.finish(); err == nil {
		t.Fatal("new coordinate concealed a missing historical marker")
	}
	if known, err := scan.match(other.Table, other.Columns, recommissionCells(other)); err != nil || !known {
		t.Fatalf("lost original marker: %v", err)
	}
	if err := scan.finish(); err != nil {
		t.Fatal(err)
	}
	if _, err := scan.match(marker.Table, marker.Columns, recommissionCells(marker)); err == nil {
		t.Fatal("duplicate live coordinate accepted")
	}
}
