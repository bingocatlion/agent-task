// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestMySQLMongoFrozenIssueReportEvidence(t *testing.T) {
	const project = "frozen-project"
	at := time.Date(2026, 10, 28, 10, 15, 0, 125000000, time.UTC)
	issue := domain.Issue{
		ID: "issue-with-no-runs", ProjectID: project, Title: "private-title", Description: "private-body", Status: "done",
		CloseSource: "manual", Kind: "requirement", Source: "local", TapdID: "tapd-17", AssigneeUserID: 31,
		LatestTaskID: "original-run", CreatedAt: at, CompletedAt: at.Add(time.Minute), DeliveryUpdatedAt: at.Add(2 * time.Minute),
		Clarification: domain.ClarificationAssessment{StartedAt: at.Add(time.Second), Summary: "private-summary"},
		Operations:    []domain.IssueOperation{{At: at.Add(time.Minute), Action: "close", Actor: "private-actor", Detail: "private-detail"}},
		RepositoryID:  "secondary-repo", RepositoryIDs: []string{"original-repo", "original-repo"},
		DeliveryState: "merged", DeliveryMRState: "merged",
		DeliveryMRs: []domain.DeliveryMR{
			{RepositoryID: "original-repo", URL: "https://github.com/example/fixture/pull/32?token=private-mr-query", State: "merged", TargetBranch: "main"},
			{RepositoryID: "secondary-repo", Project: "other/project", IID: 19, URL: "https://github.com/example/fixture/pull/20", State: "opened"},
		},
	}
	raw, err := json.Marshal(issue)
	if err != nil {
		t.Fatal(err)
	}
	report, err := projectMySQLMongoHistoricalIssueReport(issue.ID, project, raw)
	if err != nil {
		t.Fatal(err)
	}
	if report.ID != issue.ID || report.ProjectID != project || report.Status != issue.Status || report.CloseSource != issue.CloseSource ||
		report.Kind != issue.Kind || report.Source != issue.Source || report.TAPDID != issue.TapdID ||
		report.AssigneeUserID != issue.AssigneeUserID || report.LatestTaskID != issue.LatestTaskID || !report.CreatedAt.Equal(at) ||
		!report.CompletedAt.Equal(issue.CompletedAt) || !report.ClarificationStartedAt.Equal(issue.Clarification.StartedAt) ||
		!report.DeliveryUpdatedAt.Equal(issue.DeliveryUpdatedAt) || report.DeliveryState != issue.DeliveryState ||
		report.DeliveryMRState != issue.DeliveryMRState || !slices.Equal(report.RepositoryIDs, []string{"original-repo", "secondary-repo"}) ||
		!slices.Equal(report.Operations, []MySQLMongoHistoricalIssueOperation{{Action: "close", At: at.Add(time.Minute)}}) {
		t.Fatalf("Issue report lost original report facts: %+v", report)
	}
	wantMR := MySQLMongoHistoricalIssueMR{RepositoryID: "original-repo", MRProject: "github:example/fixture", MRIID: 32, State: "merged", TargetBranch: "main"}
	if !slices.Equal(report.MRs, []MySQLMongoHistoricalIssueMR{wantMR}) || !report.UnresolvedMRReferences {
		t.Fatalf("Issue report accepted conflicting references or lost stable coordinates: %+v", report)
	}
	encoded, err := json.Marshal(report)
	if err != nil || strings.Contains(string(encoded), "private-") || strings.Contains(string(encoded), "https://") {
		t.Fatalf("Issue report stored original private fields: %v", err)
	}
	if got, err := projectMySQLMongoHistoricalIssueReport(issue.ID, "another-project", raw); err == nil || got.ID != "" {
		t.Fatalf("Issue report accepted conflicting source project: %+v %v", got, err)
	}
	if got, err := projectMySQLMongoHistoricalIssueReport(issue.ID, project, make([]byte, mysqlMongoMaxIssueReportPayload+1)); err == nil || got.ID != "" {
		t.Fatalf("Issue report accepted an oversized source payload: %+v %v", got, err)
	}
}

func TestReadMySQLMongoFrozenIssueReportCoverage(t *testing.T) {
	const project = "frozen-project"
	first := MySQLMongoHistoricalIssueReport{ID: "a-unlinked", ProjectID: project, Status: "closed", CloseSource: "manual", RepositoryIDs: []string{}}
	second := MySQLMongoHistoricalIssueReport{ID: "b-linked", ProjectID: project, Status: "in_progress"}
	builder := &mysqlMongoProjectExportBuilder{snapshot: &MySQLMongoProjectSnapshot{}}
	row := func(kind, id string, fields ...any) {
		t.Helper()
		if err := builder.row(kind, id, fields...); err != nil {
			t.Fatal(err)
		}
	}
	hash := func(rows []MySQLMongoProofRow) string {
		t.Helper()
		digest, err := HashMySQLMongoProjectRowsForVersion(MySQLMongoIssueDispatchExportVersion, rows)
		if err != nil {
			t.Fatal(err)
		}
		return digest
	}
	row(mysqlMongoIssueReportHistoryRow, first.ID, first)
	row(mysqlMongoIssueReportHistoryRow, second.ID, second)
	row(mysqlMongoIssueRosterFooter, project, MySQLMongoIssueReportHistoryVersion, mysqlMongoIssueReportHistoryScope, 2)
	rows := slices.Clone(builder.snapshot.ProofRows)
	proof := MySQLMongoHistoryProof{
		ProjectID: project, ProjectVersion: MySQLMongoIssueDispatchExportVersion, SourceSHA256: hash(rows),
		IssueRosterVersion: MySQLMongoIssueReportHistoryVersion, IssueRosterRowCount: 2,
	}
	got, err := ReadMySQLMongoProjectHistory(proof, rows)
	if err != nil || !slices.Equal(got.IssueIDs, []string{first.ID, second.ID}) ||
		!reflect.DeepEqual(got.IssueReports, []MySQLMongoHistoricalIssueReport{first, second}) {
		t.Fatalf("exact approved evidence was not reproduced: %+v %v", got, err)
	}
	deny := func(proof MySQLMongoHistoryProof, rows []MySQLMongoProofRow) {
		t.Helper()
		got, err := ReadMySQLMongoProjectHistory(proof, rows)
		if err == nil || got.IssueIDs != nil || got.IssueReports != nil {
			t.Fatalf("incomplete or unapproved proof returned Issue evidence: %+v %v", got, err)
		}
	}
	builder.snapshot.ProofRows = nil
	first.Status = "done"
	row(mysqlMongoIssueReportHistoryRow, first.ID, first)
	tampered := slices.Clone(rows)
	tampered[0] = builder.snapshot.ProofRows[0]
	deny(proof, tampered)
	first.ProjectID = "foreign-project"
	row(mysqlMongoIssueReportHistoryRow, first.ID, first)
	tampered[0] = builder.snapshot.ProofRows[1]
	foreign := proof
	foreign.SourceSHA256 = hash(tampered)
	deny(foreign, tampered)
	mixed := proof
	mixed.IssueRosterVersion = MySQLMongoIssueRosterVersion
	deny(mixed, rows)
	unknown := proof
	unknown.IssueRosterVersion = 100
	deny(unknown, rows)
	missing := proof
	missing.SourceSHA256 = hash(rows[1:])
	deny(missing, rows[1:])

	builder.snapshot.ProofRows = nil
	row(mysqlMongoIssueRosterFooter, project, MySQLMongoIssueReportHistoryVersion, mysqlMongoIssueReportHistoryScope, 0)
	rows = builder.snapshot.ProofRows
	proof.IssueRosterRowCount, proof.SourceSHA256 = 0, hash(rows)
	got, err = ReadMySQLMongoProjectHistory(proof, rows)
	if err != nil || got.IssueIDs == nil || got.IssueReports == nil || len(got.IssueReports) != 0 {
		t.Fatalf("verified empty evidence was lost: %+v %v", got, err)
	}
}
