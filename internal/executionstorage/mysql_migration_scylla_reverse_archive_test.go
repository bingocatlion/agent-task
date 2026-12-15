// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"slices"
	"testing"
)

func TestScyllaReverseNativeArchiveDigest(t *testing.T) {
	original := []ScyllaMySQLNativeRow{{Table: "runner_tasks", Columns: []string{"id", "payload"}, Cells: [][]byte{[]byte("a"), nil}},
		{Table: "runner_tasks", Columns: []string{"id", "payload"}, Cells: [][]byte{[]byte("b"), {0, 0xff}}}}
	want, err := HashScyllaMySQLNativeRows(original)
	if err != nil || len(want) != 64 {
		t.Fatalf("failed initial bounded archive digest: %v", err)
	}
	if same, err := HashScyllaMySQLNativeRows(original); err != nil || same != want {
		t.Fatalf("same native archive produced different evidence: %v", err)
	}
	for _, change := range []struct {
		name string
		rows []ScyllaMySQLNativeRow
	}{
		{"different position", []ScyllaMySQLNativeRow{original[1], original[0]}},
		{"removed row", original[:1]},
		{"empty and null", []ScyllaMySQLNativeRow{{Table: "runner_tasks", Columns: []string{"id", "payload"}, Cells: [][]byte{[]byte("a"), {}}}, original[1]}},
		{"different binary bytes", []ScyllaMySQLNativeRow{original[0], {Table: "runner_tasks", Columns: []string{"id", "payload"}, Cells: [][]byte{[]byte("b"), {0, 0xfe}}}}},
	} {
		if digest, err := HashScyllaMySQLNativeRows(change.rows); err != nil || digest == want {
			t.Fatalf("archive did not bind %s: %v", change.name, err)
		}
	}
	raw, err := packScyllaMySQLNativeRow(original[0])
	if err != nil {
		t.Fatal(err)
	}
	before, after := newScyllaMySQLArchiveDigest(), newScyllaMySQLArchiveDigest()
	writeScyllaMySQLArchiveRow(before, 0, raw)
	writeScyllaMySQLArchiveRow(after, 0, append(slices.Clone(raw), ' '))
	if bytes.Equal(before.Sum(nil), after.Sum(nil)) {
		t.Fatal("archive readback digest did not bind exact persisted row bytes")
	}
}
