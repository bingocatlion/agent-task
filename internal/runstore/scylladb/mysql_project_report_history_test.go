// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
)

func TestMySQLScyllaReportHistoryRequiresApprovedTypedCoverage(t *testing.T) {
	const project = "original-project"
	base := []executionstorage.MySQLMongoProofRow{{Kind: "project", ID: project, Encoded: []byte(`[]`)}}
	complete := append(base,
		executionstorage.MySQLMongoProofRow{Kind: "mr_history_coverage", ID: project, Encoded: []byte(`[3,"source-project-mr-and-repository-anchor-census",0]`)},
		executionstorage.MySQLMongoProofRow{Kind: "insight_history_coverage", ID: project, Encoded: []byte(`[1,"project-executions-with-source-user-attribution",0]`)},
		executionstorage.MySQLMongoProofRow{Kind: "issue_roster_coverage", ID: project, Encoded: []byte(`[2,"source-project-current-issue-report-evidence",0]`)},
	)
	for _, version := range []int{executionstorage.MySQLMongoProjectExportVersion, executionstorage.MySQLMongoIssueDispatchExportVersion} {
		receipt := MySQLScyllaProjectReceipt{Version: version, MySQLScyllaProjectMigration: MySQLScyllaProjectMigration{
			ProjectID: project, ReportHistory: true,
		}}
		approve := func(rows []executionstorage.MySQLMongoProofRow) {
			t.Helper()
			var err error
			receipt.SourceSHA256, err = executionstorage.HashMySQLMongoProjectRowsForVersion(version, rows)
			if err != nil {
				t.Fatal(err)
			}
		}
		approve(complete)
		if err := receipt.verifyReportHistory(complete); err != nil {
			t.Fatalf("export version %d rejected explicit empty history: %v", version, err)
		}
		receipt.Counts.MRRepositoryAnchors = 1
		if err := receipt.verifyReportHistory(complete); err == nil {
			t.Fatalf("export version %d accepted an incorrect repository anchor count", version)
		}
		receipt.Counts.MRRepositoryAnchors = 0
		changed := append([]executionstorage.MySQLMongoProofRow(nil), complete...)
		changed[2].ID = "different-project"
		if err := receipt.verifyReportHistory(changed); err == nil {
			t.Fatalf("export version %d accepted different bytes from the approved digest", version)
		}
		approve(changed)
		if err := receipt.verifyReportHistory(changed); err == nil {
			t.Fatalf("export version %d accepted a different project's Insight coverage", version)
		}
		linked := executionstorage.MySQLMongoProofRow{Kind: "issue_scope", ID: "missing-issue", Encoded: []byte(`["original-project"]`)}
		if version == executionstorage.MySQLMongoIssueDispatchExportVersion {
			linked.Kind = "issue_dispatch_anchor"
			linked.Encoded = []byte(`[{"ID":"missing-issue","Exists":false},null]`)
			rows := append([]executionstorage.MySQLMongoProofRow{linked}, complete...)
			approve(rows)
			if err := receipt.verifyReportHistory(rows); err != nil {
				t.Fatalf("v2 empty report roster rejected a deleted Issue dispatch anchor: %v", err)
			}
			linked.Encoded = []byte(`[{"ID":"missing-issue","Exists":true},null]`)
		}
		missingIssue := append([]executionstorage.MySQLMongoProofRow{linked}, complete...)
		approve(missingIssue)
		if err := receipt.verifyReportHistory(missingIssue); err == nil || !strings.Contains(err.Error(), "roster differs") {
			t.Fatalf("export version %d accepted a report roster without its frozen live Issue: %v", version, err)
		}
		approve(base)
		if err := receipt.verifyReportHistory(base); err == nil {
			t.Fatalf("export version %d accepted missing history footers", version)
		}
		receipt.ReportHistory = false
		if err := receipt.verifyReportHistory(base); err != nil {
			t.Fatalf("export version %d rejected the original stage profile: %v", version, err)
		}
	}
}

func TestMySQLScyllaReportHistoryStageStaysOffline(t *testing.T) {
	digest := strings.Repeat("a", 64)
	intent := MySQLScyllaHandoffIntent{
		Stage: MySQLScyllaProjectMigration{
			BatchID: "batch", ProjectID: "project", SourceIdentitySHA256: digest, SourceSHA256: digest, TargetIdentitySHA256: digest,
		},
		VerifiedStageSHA256: digest, RuntimeRole: "worker_role",
	}
	if err := intent.Validate(); err != nil {
		t.Fatal(err)
	}
	intent.Stage.ReportHistory = true
	if err := intent.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := intent.validateDecision("authorized"); err == nil || !strings.Contains(err.Error(), "cannot authorize") {
		t.Fatalf("historical report stage could authorize runtime: %v", err)
	}
	if err := intent.validateDecision("aborted"); err != nil {
		t.Fatalf("historical report stage could not record an offline abort: %v", err)
	}
}
