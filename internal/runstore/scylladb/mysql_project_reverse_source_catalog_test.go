// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/gocql/gocql"
)

func TestScyllaReverseSnapshotSelectsIssueDispatchCatalog(t *testing.T) {
	v25, err := reverseSourceTables()
	if err != nil {
		t.Fatal(err)
	}
	v26, err := reverseSourceTablesForCatalog(catalogMySQLIssueDispatchVersion)
	if err != nil {
		t.Fatal(err)
	}
	if len(v26) != len(v25)+1 || slices.ContainsFunc(v25, func(table catalogTable) bool {
		return table.name == mysqlIssueDispatchImportTable
	}) || slices.ContainsFunc(v26, func(table catalogTable) bool { return table.name == scyllaProjectRestoreTable }) {
		t.Fatal("the Issue dispatch catalog transport differs from the v25 base plus its sole archive")
	}
	index := slices.IndexFunc(v26, func(table catalogTable) bool { return table.name == mysqlIssueDispatchImportTable })
	if index < 0 {
		t.Fatal("the v26 native snapshot omitted the Issue dispatch archive")
	}
	archive := v26[index]
	if archive.ttl != 0 || !maps.Equal(archive.columns, map[string]catalogColumn{
		"issue_id":   {"text", "partition_key", "none", 0},
		"kind":       {"int", "clustering", "asc", 0},
		"entry_id":   {"text", "clustering", "asc", 1},
		"project_id": {"text", "regular", "none", -1},
		"payload":    {"blob", "regular", "none", -1},
	}) {
		t.Fatal("the v26 snapshot omitted exact archive primary key or payload shape")
	}
	base := append(slices.Clone(v26[:index]), v26[index+1:]...)
	for i := range v25 {
		if base[i].name != v25[i].name || base[i].comment != v25[i].comment || base[i].ttl != v25[i].ttl ||
			!maps.Equal(base[i].columns, v25[i].columns) {
			t.Fatalf("v26 unexpectedly changed the v25 table %s", v25[i].name)
		}
	}
	if _, err := reverseSourceTablesForCatalog(27); err == nil {
		t.Fatal("unknown catalog version accepted by the reverse snapshot")
	}
}

func TestScyllaReverseSnapshotVersionedFraming(t *testing.T) {
	header, err := reverseSourceSnapshotHeader("fixture", mySQLReverseSourceCatalog)
	if err != nil {
		t.Fatal(err)
	}
	if raw, err := json.Marshal(header); err != nil || string(raw) != `["scylladb-reverse-native-cells-v1","fixture",25]` {
		t.Fatalf("v25 native snapshot header changed: %s %v", raw, err)
	}
	id := gocql.UUID{1}
	table := catalogTable{name: "fixture_table", comment: "fixture:example", columns: catalogColumns("id", "text", map[string]string{"body": "blob"})}
	if raw, err := json.Marshal(reverseSourceSnapshotTable(mySQLReverseSourceCatalog, table, id, nil)); err != nil ||
		string(raw) != `["fixture_table","01000000-0000-0000-0000-000000000000",null]` {
		t.Fatalf("v25 native snapshot table frame changed: %s %v", raw, err)
	}

	header, err = reverseSourceSnapshotHeader("fixture", catalogMySQLIssueDispatchVersion)
	if err != nil || len(header) != 5 || header[0] != "scylladb-reverse-native-cells-v2" || header[3] != mysqlIssueDispatchCatalogFile {
		t.Fatalf("v26 native snapshot header omitted the exact catalog release: %v %v", header, err)
	}
	releaseDigest, ok := header[4].(string)
	if !ok || !validMySQLHistorySHA256(releaseDigest) {
		t.Fatalf("v26 native snapshot header omitted the release digest: %v", header)
	}
	encode := func(table catalogTable, id gocql.UUID) []byte {
		t.Helper()
		raw, err := json.Marshal(reverseSourceSnapshotTable(catalogMySQLIssueDispatchVersion, table, id, nil))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	exact := encode(table, id)
	if string(exact) != `["fixture_table","01000000-0000-0000-0000-000000000000","fixture:example",0,[["body","blob","regular","none",-1],["id","text","partition_key","none",0]],null]` {
		t.Fatalf("v26 native snapshot table frame does not bind canonical physical shape: %s", exact)
	}
	changed := table
	changed.columns = maps.Clone(table.columns)
	changed.columns["body"] = catalogColumn{"text", "regular", "none", -1}
	if bytes.Equal(encode(changed, id), exact) || bytes.Equal(encode(table, gocql.UUID{2}), exact) {
		t.Fatal("v26 native snapshot digest input ignored a schema change or table replacement")
	}
}
