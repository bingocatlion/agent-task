// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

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

func TestScyllaNativeIssueReverseSourceFormatSeparation(t *testing.T) {
	const native = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	const baseline = executionstorage.ScyllaMySQLReverseIssueDispatchFormat
	v2, err := reverseSourceSnapshotHeaderForFormat("fixture", catalogMySQLIssueDispatchVersion, baseline)
	if err != nil {
		t.Fatal(err)
	}
	v3, err := reverseSourceSnapshotHeaderForFormat("fixture", catalogMySQLIssueDispatchVersion, native)
	if err != nil {
		t.Fatal(err)
	}
	if v3[0] != "scylladb-reverse-native-cells-v3" || v2[0] != "scylladb-reverse-native-cells-v2" ||
		!slices.Equal(v2[1:], v3[1:]) {
		t.Fatalf("the two proof domains must bind the same audited v26 catalog with distinct encodings: %v %v", v2, v3)
	}
	if _, err := reverseSourceSnapshotHeaderForFormat("fixture", mySQLReverseSourceCatalog, native); err == nil {
		t.Fatal("the native Issue snapshot accepted a v25 source")
	}
	if _, err := reverseSourceCatalogForFormat(executionstorage.MySQLMongoProjectExportVersion, native); err == nil {
		t.Fatal("the native Issue fence accepted a v1 MySQL export")
	}
	if catalog, err := reverseSourceCatalogForFormat(executionstorage.MySQLMongoIssueDispatchExportVersion, native); err != nil ||
		catalog != catalogMySQLIssueDispatchVersion {
		t.Fatalf("the native Issue fence did not bind the v26 Issue dispatch catalog: %d %v", catalog, err)
	}
	decided := time.Date(2026, time.October, 3, 9, 8, 7, 0, time.UTC)
	fence := MySQLScyllaReverseSourceReceipt{
		Kind: mySQLReverseSourceKind, Version: native, Scope: mySQLReverseSourceScope,
		CatalogVersion: catalogMySQLIssueDispatchVersion, SealedAt: decided.Add(time.Second),
	}
	raw, err := json.Marshal(fence)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := hashMySQLScyllaReport(fence)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := decodeReverseSourceFence(raw, decided, digest); err != nil || got != fence {
		t.Fatalf("the exact format 3 receipt failed verification: %+v %v", got, err)
	}
	fence.Version = baseline
	downgraded, err := json.Marshal(fence)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeReverseSourceFence(downgraded, decided, digest); err == nil {
		t.Fatal("changing the authenticated format did not invalidate the receipt digest")
	}
	if _, err := decodeReverseSourceFence(append(raw, ' '), decided, digest); err == nil {
		t.Fatal("the native Issue fence accepted altered native receipt bytes")
	}
}
