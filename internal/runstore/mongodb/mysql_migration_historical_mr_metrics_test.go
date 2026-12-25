// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestMySQLMongoHistoricalMRMetricsRequiresBothVerifiedArchives(t *testing.T) {
	const project = "frozen-source-project"
	source := strings.Repeat("a", 64)
	stage := mysqlMongoVerifiedStage{
		MySQLMongoProjectReceipt: MySQLMongoProjectReceipt{
			Kind: "mysql-mongodb-project-stage", MySQLMongoProjectMigration: MySQLMongoProjectMigration{ProjectID: project, SourceSHA256: source},
			MRHistoryVersion: executionstorage.MySQLMongoMRHistoryVersion, IssueRosterVersion: executionstorage.MySQLMongoIssueRosterVersion,
		},
		proof: mysqlMongoIssueDispatchProof{
			history: executionstorage.MySQLMongoProjectHistory{
				ProjectID: project, SourceSHA256: source, MRVersion: executionstorage.MySQLMongoMRHistoryVersion,
				IssueRosterVersion: executionstorage.MySQLMongoIssueRosterVersion, IssueIDs: []string{},
			},
		},
	}
	window := MySQLMongoHistoricalMRWindow{From: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)}
	got, err := projectMySQLMongoHistoricalMRMetrics(stage, window)
	if err != nil || got.ProjectID != project || got.SourceSHA256 != source || got.MergedMRs != 0 ||
		got.MergedMRsMissingTime != 0 || got.Trend == nil || len(got.Trend) != 0 || got.IssueCount != 0 {
		t.Fatalf("verified empty archives did not return an explicit zero: %+v %v", got, err)
	}
	reject := func(stage mysqlMongoVerifiedStage) {
		t.Helper()
		got, err := projectMySQLMongoHistoricalMRMetrics(stage, window)
		if !errors.Is(err, ErrMySQLMongoHistoricalMRMetricsUnavailable) || got.ProjectID != "" || got.Trend != nil {
			t.Fatalf("unverified history looked like an empty verified result: %+v %v", got, err)
		}
	}
	missingMR := stage
	missingMR.MRHistoryVersion, missingMR.proof.history.MRVersion = 0, 0
	reject(missingMR)
	missingRoster := stage
	missingRoster.IssueRosterVersion, missingRoster.proof.history.IssueRosterVersion = 0, 0
	missingRoster.proof.history.IssueIDs = nil
	reject(missingRoster)
	wrongSource := stage
	wrongSource.proof.history.SourceSHA256 = strings.Repeat("b", 64)
	reject(wrongSource)

	// Even an address present in the source roster does not make a baseline
	// promotion a feature delivery. Poll time cannot substitute for merge time.
	stage.proof.history.IssueIDs = []string{domain.BaselinePromoteIssueID, "quoted-issue"}
	stage.IssueRosterRowCount = len(stage.proof.history.IssueIDs)
	stage.proof.history.MR = []executionstorage.MySQLMongoHistoricalMR{
		{ProjectID: project, IssueID: domain.BaselinePromoteIssueID, MRIID: 1,
			State: sql.NullString{String: "merged", Valid: true}, MergedAt: sql.NullTime{Time: window.From, Valid: true}},
		{ProjectID: project, IssueID: "quoted-issue", MRIID: 2,
			State: sql.NullString{String: "merged", Valid: true}, CheckedAt: sql.NullTime{Time: window.From, Valid: true}},
	}
	stage.MRHistoryRowCount = len(stage.proof.history.MR)
	got, err = projectMySQLMongoHistoricalMRMetrics(stage, window)
	if err != nil || got.MergedMRs != 0 || got.MergedMRsMissingTime != 1 || len(got.Trend) != 0 {
		t.Fatalf("baseline promotion or poll clock supplied a merge date: %+v %v", got, err)
	}
	badWindow := window
	badWindow.Grain = "unsupported"
	if _, err := projectMySQLMongoHistoricalMRMetrics(stage, badWindow); err == nil || errors.Is(err, ErrMySQLMongoHistoricalMRMetricsUnavailable) {
		t.Fatalf("invalid query was reported as unavailable history: %v", err)
	}
	stage.proof.history.MR[1].IssueID = "outside-original-roster"
	reject(stage)
}
