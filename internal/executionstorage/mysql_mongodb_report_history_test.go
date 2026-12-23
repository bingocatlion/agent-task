// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestReadMySQLMongoProjectHistory(t *testing.T) {
	const project = "original-project"
	at := time.Date(2026, 10, 3, 9, 8, 7, 654321000, time.UTC)
	builder := &mysqlMongoProjectExportBuilder{snapshot: &MySQLMongoProjectSnapshot{}}
	row := func(kind, id string, fields ...any) {
		t.Helper()
		if err := builder.row(kind, id, fields...); err != nil {
			t.Fatal(err)
		}
	}
	row("dispatch", "immutable-base", "original dispatch proof")
	original := mysqlMongoMRHistoryState{
		ProjectID: project, IssueID: "issue-without-dispatch-anchor", MRProject: "provider/repository", MRIID: 27,
		State: sql.NullString{String: "merged", Valid: true}, TargetBranch: sql.NullString{String: "main", Valid: true},
		URL:      sql.NullString{String: "https://example.invalid/private-url", Valid: true},
		MergedAt: sql.NullTime{Time: at, Valid: true}, CheckedAt: sql.NullTime{Time: at.Add(time.Hour), Valid: true},
	}
	row(mysqlMongoMRHistoryRow, original.key(), original)
	row(mysqlMongoMRHistoryHeader, project, MySQLMongoMRHistoryVersion, mysqlMongoMRHistoryScope, 1)
	execution := domain.InsightExecution{
		ID: "record", ExternalExecutionID: "provider-execution",
		Type: "workflow_execution", Workflow: domain.InsightWorkflow{ID: "build", Name: "Build"},
		ExternalUserID: "original-member", StartedAt: at.Add(-time.Second), FinishedAt: at,
		Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "fixture", Model: "fixture", OutputTokens: 5}},
	}
	payload, err := json.Marshal(execution)
	if err != nil {
		t.Fatal(err)
	}
	record := mysqlMongoInsightHistoryExecution{
		ID: insightHistoryKey("frozen-source", execution.ID), ExecutionKey: insightHistoryKey("frozen-source", execution.ExternalExecutionID),
		SourceID: "frozen-source", ProjectID: project, UserID: 77, FinishedAt: at, ReceivedAt: at.Add(time.Minute),
		ContentSHA256: insightHistoryDigest(payload), Execution: execution,
	}
	row(mysqlMongoInsightHistoryRow, record.ID, record)
	row(mysqlMongoInsightHistoryHeader, project, MySQLMongoInsightHistoryVersion, mysqlMongoInsightHistoryScope, 1)

	hash := func(rows []MySQLMongoProofRow) string {
		t.Helper()
		digest, err := HashMySQLMongoProjectRowsForVersion(MySQLMongoIssueDispatchExportVersion, rows)
		if err != nil {
			t.Fatal(err)
		}
		return digest
	}
	rows := builder.snapshot.ProofRows
	proof := MySQLMongoHistoryProof{
		ProjectID: project, ProjectVersion: MySQLMongoIssueDispatchExportVersion, SourceSHA256: hash(rows),
		MRVersion: MySQLMongoMRHistoryVersion, MRRowCount: 1, InsightVersion: MySQLMongoInsightHistoryVersion, InsightRowCount: 1,
	}
	got, err := ReadMySQLMongoProjectHistory(proof, rows)
	if err != nil || got.ProjectID != project || got.SourceSHA256 != proof.SourceSHA256 || len(got.MR) != 1 || len(got.Insight) != 1 {
		t.Fatalf("verified history: %+v %v", got, err)
	}
	if mr := got.MR[0]; mr.ProjectID != project || mr.IssueID != original.IssueID || mr.MRProject != original.MRProject || mr.MRIID != original.MRIID ||
		mr.State != original.State || mr.TargetBranch != original.TargetBranch || mr.MergedAt != original.MergedAt || mr.CheckedAt != original.CheckedAt {
		t.Fatalf("original MR scope or its independent clocks changed: %+v", mr)
	}
	if item := got.Insight[0]; item.Observation.ID != record.ID || item.ExecutionKey != record.ExecutionKey ||
		item.Observation.SourceID != record.SourceID || item.Observation.ProjectID != project || item.Observation.UserID != 77 ||
		item.Observation.Value.Usage[0].OutputTokens != 5 || item.ContentSHA256 != record.ContentSHA256 || item.ReceivedAt != record.ReceivedAt {
		t.Fatalf("original Insight identity or evidence changed: %+v", item)
	}
	sanitized, err := json.Marshal(got)
	if err != nil || strings.Contains(string(sanitized), "/private-url") {
		t.Fatalf("typed historical evidence exposed a private MR URL: %v", err)
	}
	validateDenied := func(proof MySQLMongoHistoryProof, rows []MySQLMongoProofRow) {
		t.Helper()
		result, err := ReadMySQLMongoProjectHistory(proof, rows)
		if err == nil || result.ProjectID != "" || len(result.MR) != 0 || len(result.Insight) != 0 || result.IssueIDs != nil {
			t.Fatalf("unapproved scope or incomplete proof returned evidence: %+v %v", result, err)
		}
	}
	tampered := slices.Clone(rows)
	tampered[0].ID = "modified-base"
	validateDenied(proof, tampered)
	tampered = slices.Clone(rows)
	tampered[1].ID = "unproven-mr"
	validateDenied(proof, tampered)
	reapproved := proof
	reapproved.SourceSHA256 = hash(tampered)
	validateDenied(reapproved, tampered)
	missingMR := proof
	missingMR.MRVersion, missingMR.MRRowCount = 0, 0
	validateDenied(missingMR, rows)
	foreign := proof
	foreign.ProjectID = "target-project-after-issue-moved"
	validateDenied(foreign, rows)

	// The extra scoped roster follows the existing independent archives.
	builder.snapshot.ProofRows = slices.Clone(rows)
	row(mysqlMongoIssueRosterRow, original.IssueID, project)
	row(mysqlMongoIssueRosterRow, "never-dispatched-or-linked", project)
	row(mysqlMongoIssueRosterFooter, project, MySQLMongoIssueRosterVersion, mysqlMongoIssueRosterScope, 2)
	withRoster := builder.snapshot.ProofRows
	rosterProof := proof
	rosterProof.IssueRosterVersion, rosterProof.IssueRosterRowCount = MySQLMongoIssueRosterVersion, 2
	rosterProof.SourceSHA256 = hash(withRoster)
	result, err := ReadMySQLMongoProjectHistory(rosterProof, withRoster)
	if err != nil || !slices.Equal(result.IssueIDs, []string{original.IssueID, "never-dispatched-or-linked"}) ||
		result.IssueRosterVersion != MySQLMongoIssueRosterVersion || result.IssueReports != nil || len(result.MR) != 1 || len(result.Insight) != 1 {
		t.Fatalf("verified roster changed the other archives: %+v %v", result, err)
	}
	hiddenRoster := proof
	hiddenRoster.SourceSHA256 = rosterProof.SourceSHA256
	validateDenied(hiddenRoster, withRoster)
	tampered = slices.Clone(withRoster)
	tampered[len(rows)].Encoded = []byte(`["destination-after-move"]`)
	rosterProof.SourceSHA256 = hash(tampered)
	validateDenied(rosterProof, tampered)
	tampered = slices.Clone(withRoster)
	tampered[len(rows)+1].ID = original.IssueID
	rosterProof.SourceSHA256 = hash(tampered)
	validateDenied(rosterProof, tampered)
	tampered = slices.Clone(withRoster)
	tampered[len(rows)].ID = "ahead-of-original"
	rosterProof.SourceSHA256 = hash(tampered)
	validateDenied(rosterProof, tampered)

	// An audited empty archive is distinguishable from an absent version.
	legacyRows := slices.Clone(rows[:1])
	legacy := MySQLMongoHistoryProof{ProjectID: project, ProjectVersion: proof.ProjectVersion, SourceSHA256: hash(legacyRows)}
	if result, err := ReadMySQLMongoProjectHistory(legacy, legacyRows); err != nil || result.MRVersion != 0 || result.InsightVersion != 0 ||
		result.IssueRosterVersion != 0 || result.IssueIDs != nil {
		t.Fatalf("unversioned history changed: %+v %v", result, err)
	}
	builder.snapshot.ProofRows = legacyRows
	row(mysqlMongoMRHistoryHeader, project, MySQLMongoMRHistoryVersion, mysqlMongoMRHistoryScope, 0)
	row(mysqlMongoInsightHistoryHeader, project, MySQLMongoInsightHistoryVersion, mysqlMongoInsightHistoryScope, 0)
	emptyRows := builder.snapshot.ProofRows
	empty := proof
	empty.MRRowCount, empty.InsightRowCount, empty.SourceSHA256 = 0, 0, hash(emptyRows)
	if result, err := ReadMySQLMongoProjectHistory(empty, emptyRows); err != nil ||
		result.MRVersion != proof.MRVersion || result.InsightVersion != proof.InsightVersion || len(result.MR) != 0 || len(result.Insight) != 0 {
		t.Fatalf("verified empty coverage lost: %+v %v", result, err)
	}
	row(mysqlMongoIssueRosterFooter, project, MySQLMongoIssueRosterVersion, mysqlMongoIssueRosterScope, 0)
	emptyRows = builder.snapshot.ProofRows
	empty.IssueRosterVersion = MySQLMongoIssueRosterVersion
	empty.SourceSHA256 = hash(emptyRows)
	if result, err := ReadMySQLMongoProjectHistory(empty, emptyRows); err != nil ||
		result.IssueRosterVersion != MySQLMongoIssueRosterVersion || result.IssueIDs == nil || len(result.IssueIDs) != 0 {
		t.Fatalf("verified empty Issue roster was lost: %+v %v", result, err)
	}
}
