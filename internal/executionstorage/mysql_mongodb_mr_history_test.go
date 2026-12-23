// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"database/sql"
	"encoding/json"
	"slices"
	"testing"
	"time"
)

func TestMySQLMongoMRHistoryProof(t *testing.T) {
	const project = "original-project"
	builder := &mysqlMongoProjectExportBuilder{snapshot: &MySQLMongoProjectSnapshot{}}
	if err := builder.row("dispatch", "original", "present"); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 10, 3, 9, 8, 7, 654321000, time.UTC)
	merged := mysqlMongoMRHistoryState{ProjectID: project, IssueID: "original-issue", MRProject: "host/path",
		MRIID: 2, State: sql.NullString{String: "merged", Valid: true}, URL: sql.NullString{Valid: true},
		MergedAt: sql.NullTime{Time: at, Valid: true}, RegisteredBy: sql.NullInt64{Int64: 9007199254741031, Valid: true}}
	opened := mysqlMongoMRHistoryState{ProjectID: project, IssueID: "later-issue", MRProject: merged.MRProject, MRIID: 10}
	for _, state := range []mysqlMongoMRHistoryState{merged, opened} {
		if err := builder.row(mysqlMongoMRHistoryRow, state.key(), state); err != nil {
			t.Fatal(err)
		}
	}
	if err := builder.row(mysqlMongoMRHistoryHeader, project, MySQLMongoMRHistoryVersion, mysqlMongoMRHistoryScope, 2); err != nil {
		t.Fatal(err)
	}
	rows := builder.snapshot.ProofRows
	if err := VerifyMySQLMongoMRHistoryProof(project, 0, 0, rows[:1]); err != nil {
		t.Fatalf("legacy proof changed: %v", err)
	}
	if err := VerifyMySQLMongoMRHistoryProof(project, 1, 2, rows); err != nil {
		t.Fatalf("exact original proof refused: %v", err)
	}
	var payload [1]mysqlMongoMRHistoryState
	if err := json.Unmarshal(rows[1].Encoded, &payload); err != nil || payload[0] != merged {
		t.Fatal("exact nullable and high-precision MR cells did not round trip")
	}
	badID := slices.Clone(rows)
	badID[1].ID = opened.key()
	wrongOrder := slices.Clone(rows)
	wrongOrder[1], wrongOrder[2] = wrongOrder[2], wrongOrder[1]
	for _, tc := range []struct {
		name, project  string
		version, count int
		rows           []MySQLMongoProofRow
	}{
		{"coverage unspecified", project, 0, 0, rows},
		{"wrong project", "another-project", 1, 2, rows},
		{"wrong count", project, 1, 1, rows},
		{"wrong key", project, 1, 2, badID},
		{"reordered", project, 1, 2, wrongOrder},
		{"missing observation", project, 1, 2, slices.Delete(slices.Clone(rows), 1, 2)},
		{"missing coverage", project, 1, 2, rows[:3]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := VerifyMySQLMongoMRHistoryProof(tc.project, tc.version, tc.count, tc.rows); err == nil {
				t.Fatal("incomplete or rewritten archive passed verification")
			}
		})
	}
}

func TestMySQLMongoMRLineageProof(t *testing.T) {
	const project = "original-project"
	state := mysqlMongoMRHistoryState{ProjectID: project, IssueID: "original-issue",
		MRProject: "ghe:reviews.example.test/team/repository", MRIID: 2}
	lineage := MySQLMongoMRSourceLineage{RepositoryEvidence: mysqlMongoMRLineageScoped, RepositoryID: "original-repository",
		Provider: "github", Host: "reviews.example.test", RemoteRepository: "team/repository"}
	for _, tc := range []struct {
		name    string
		lineage MySQLMongoMRSourceLineage
		valid   bool
	}{
		{name: "scoped repository", lineage: lineage, valid: true},
		{name: "missing repository identity", lineage: MySQLMongoMRSourceLineage{
			RepositoryEvidence: mysqlMongoMRLineageScoped,
			Provider:           "github", Host: "reviews.example.test", RemoteRepository: "team/repository",
		}},
		{name: "foreign host", lineage: MySQLMongoMRSourceLineage{
			RepositoryEvidence: mysqlMongoMRLineageScoped, RepositoryID: "original-repository",
			Provider: "github", Host: "other.example.test", RemoteRepository: "team/repository",
		}},
		{name: "unexpected repository identity", lineage: MySQLMongoMRSourceLineage{
			RepositoryEvidence: mysqlMongoMRLineageUnscoped, RepositoryID: "foreign-repository",
			Provider: "github", Host: "reviews.example.test", RemoteRepository: "team/repository",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := mysqlMongoProjectExportBuilder{snapshot: &MySQLMongoProjectSnapshot{}}
			if err := builder.row(mysqlMongoMRHistoryRow, state.key(), state, tc.lineage); err != nil {
				t.Fatal(err)
			}
			if err := builder.row(mysqlMongoMRHistoryHeader, project, MySQLMongoMRLineageVersion, mysqlMongoMRLineageScope, 1); err != nil {
				t.Fatal(err)
			}
			rows := builder.snapshot.ProofRows
			err := VerifyMySQLMongoMRHistoryProof(project, MySQLMongoMRLineageVersion, 1, rows)
			if (err == nil) != tc.valid {
				t.Fatalf("incorrect typed v2 lineage verification: %v", err)
			}
			if err := VerifyMySQLMongoMRHistoryProof(project, MySQLMongoMRHistoryVersion, 1, rows); err == nil {
				t.Fatal("v2 rows were accepted as v1 evidence")
			}
		})
	}
}
