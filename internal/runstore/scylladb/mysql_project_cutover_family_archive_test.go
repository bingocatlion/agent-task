// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/gocql/gocql"
)

func TestScyllaCutoverFamilyArchiveVerifiesExactCells(t *testing.T) {
	makeArchive := func() (MySQLScyllaCutoverFamilyArchive, string) {
		t.Helper()
		archive := MySQLScyllaCutoverFamilyArchive{Kind: cutoverFamilyArchiveKind, Keyspace: "execution_tls",
			Plan: MySQLScyllaCutoverFamilyReturnPlan{Kind: "scylladb-mysql-cutover-family-return-plan", Format: cutoverFamilyReturnSnapshotFormat,
				CatalogVersion: scyllaCutoverRunFamilyVersion, VerifiedCutoverSHA256: strings.Repeat("a", 64),
				VerifiedFamilySHA256: strings.Repeat("b", 64), NativeRows: 1, RootRuns: 1}}
		tables, err := cutoverFamilyReturnTables()
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.New()
		encode := json.NewEncoder(digest)
		if err := encode.Encode(cutoverFamilySnapshotHeader(archive.Keyspace, archive.Plan.VerifiedCutoverSHA256, archive.Plan.VerifiedFamilySHA256)); err != nil {
			t.Fatal(err)
		}
		for i, table := range tables {
			entry := scyllaCutoverFamilyArchiveTable{Name: table.name, ID: gocql.UUID{byte(i + 1)}, Rows: [][][]byte{}}
			var digests [][sha256.Size]byte
			if table.name == runCommandTable {
				keys, values, err := reverseSourceColumns(table)
				if err != nil || len(keys) != 1 {
					t.Fatalf("unexpected command table shape: %v", err)
				}
				row := make([][]byte, len(keys)+len(values))
				row[0] = []byte("command-coordinate")
				entry.Rows = append(entry.Rows, row)
				cells := make([]reverseSourceCell, len(row))
				cells[0].data = row[0]
				digests = append(digests, reverseSourceRowDigest(cells))
			}
			if err := encode.Encode(reverseSourceSnapshotTable(archive.Plan.CatalogVersion, table, entry.ID, digests)); err != nil {
				t.Fatal(err)
			}
			archive.Tables = append(archive.Tables, entry)
		}
		archive.Plan.NativeSnapshotSHA256 = hex.EncodeToString(digest.Sum(nil))
		planSHA, err := hashMySQLScyllaReport(archive.Plan)
		if err != nil {
			t.Fatal(err)
		}
		return archive, planSHA
	}
	archive, planSHA := makeArchive()
	if err := archive.Verify(planSHA); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(archive)
	if err != nil {
		t.Fatal(err)
	}
	var offline MySQLScyllaCutoverFamilyArchive
	if err := json.Unmarshal(raw, &offline); err != nil || offline.Verify(planSHA) != nil {
		t.Fatalf("archive failed independent decode and verification: %v", err)
	}
	for _, sample := range []struct {
		name   string
		mutate func(*MySQLScyllaCutoverFamilyArchive)
	}{
		{"plan mismatch", func(a *MySQLScyllaCutoverFamilyArchive) { a.Plan.RootRuns++ }},
		{"physical table replacement", func(a *MySQLScyllaCutoverFamilyArchive) { a.Tables[0].ID[6] = 1 }},
		{"empty instead of null", func(a *MySQLScyllaCutoverFamilyArchive) {
			for _, table := range a.Tables {
				if table.Name == runCommandTable {
					table.Rows[0][1] = []byte{}
				}
			}
		}},
	} {
		t.Run(sample.name, func(t *testing.T) {
			altered, expected := makeArchive()
			sample.mutate(&altered)
			if err := altered.Verify(expected); err == nil {
				t.Fatal("accepted an archive that changed the authorized snapshot")
			}
		})
	}
}
