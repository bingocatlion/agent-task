// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

var ErrMySQLMongoHistoricalMRMetricsUnavailable = errors.New("MongoDB historical MR metrics require verified MySQL Issue roster and MR archives")

type MySQLMongoHistoricalMRWindow struct {
	From, To time.Time
	Grain    string
	TimeZone string
}

// MySQLMongoHistoricalMRMetrics describes the original project in one
// approved source snapshot. The counts describe raw merged ledger rows.
// Provider, repository and Run attribution need separate evidence.
type MySQLMongoHistoricalMRMetrics struct {
	Scope                string                             `json:"scope"`
	ProjectID            string                             `json:"projectId"`
	SourceSHA256         string                             `json:"sourceSha256"`
	IssueCount           int                                `json:"issueCount"`
	Archive              MySQLMongoHistoricalMRArchive      `json:"archive"`
	From                 time.Time                          `json:"from"`
	To                   time.Time                          `json:"to"`
	Grain                string                             `json:"grain"`
	TimeZone             string                             `json:"timeZone"`
	MergedMRs            int                                `json:"mergedMrs"`
	MergedMRsMissingTime int                                `json:"mergedMrsMissingTime"`
	Trend                []MySQLMongoHistoricalMRMergePoint `json:"trend"`
}

// MySQLMongoHistoricalMRArchive describes the verified raw input before the
// merge-state and time filters are applied.
type MySQLMongoHistoricalMRArchive struct {
	BatchID              string `json:"batchId"`
	SourceIdentitySHA256 string `json:"sourceIdentitySha256"`
	TargetIdentitySHA256 string `json:"targetIdentitySha256"`
	MRHistoryVersion     int    `json:"mrHistoryVersion"`
	MRHistoryRowCount    int    `json:"mrHistoryRowCount"`
	IssueRosterVersion   int    `json:"issueRosterVersion"`
	IssueRosterRowCount  int    `json:"issueRosterRowCount"`
}

type MySQLMongoHistoricalMRMergePoint = domain.BusinessHistoricalMRPoint

// ReadMySQLMongoHistoricalMRMetrics uses the offline candidate's authenticated
// independent reader and exact approved migration intent. It re-verifies the
// stage in the same snapshot as the aggregate. Native MR rows and current
// Issue ownership are outside this historical projection.
func ReadMySQLMongoHistoricalMRMetrics(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, window MySQLMongoHistoricalMRWindow,
) (MySQLMongoHistoricalMRMetrics, error) {
	var zero MySQLMongoHistoricalMRMetrics
	if err := intent.Validate(candidate); err != nil {
		return zero, err
	}
	target, err := openMySQLMongoCandidate(ctx, db, candidate, false)
	if err != nil {
		return zero, err
	}
	return transaction(ctx, target.execution.Client(), func(tx context.Context) (MySQLMongoHistoricalMRMetrics, error) {
		if err := checkMySQLMongoRuntimeStopped(tx, target.execution); err != nil {
			return zero, err
		}
		if err := checkMySQLMongoRuntimeFence(tx, target.execution, intent.TargetIdentitySHA256, target.journal.Database().Name()); err != nil {
			return zero, err
		}
		stage, err := validateMySQLMongoProjectReceipt(tx, target, intent, true)
		if err != nil {
			return zero, err
		}
		return projectMySQLMongoHistoricalMRMetrics(stage, window)
	})
}

func projectMySQLMongoHistoricalMRMetrics(stage mysqlMongoVerifiedStage, window MySQLMongoHistoricalMRWindow) (
	MySQLMongoHistoricalMRMetrics, error,
) {
	var zero MySQLMongoHistoricalMRMetrics
	history := stage.proof.history
	if stage.Kind != "mysql-mongodb-project-stage" || stage.TargetWriteAuthorized || stage.ProjectID == "" ||
		history.ProjectID != stage.ProjectID || !mongoMigrationSHA(stage.SourceSHA256) || history.SourceSHA256 != stage.SourceSHA256 ||
		(history.MRVersion != executionstorage.MySQLMongoMRHistoryVersion && history.MRVersion != executionstorage.MySQLMongoMRLineageVersion &&
			history.MRVersion != executionstorage.MySQLMongoMRRepositoryAnchorsVersion) ||
		!executionstorage.HasMySQLMongoIssueRoster(history.IssueRosterVersion) ||
		history.MRVersion != stage.MRHistoryVersion || history.IssueRosterVersion != stage.IssueRosterVersion ||
		history.IssueIDs == nil || len(history.MR) != stage.MRHistoryRowCount || len(history.IssueIDs) != stage.IssueRosterRowCount {
		return zero, ErrMySQLMongoHistoricalMRMetricsUnavailable
	}
	report, err := executionstorage.ProjectFrozenHistoricalMRReport(history, domain.AnalyticsFilter{
		From: window.From, To: window.To, Grain: window.Grain, TimeZone: window.TimeZone,
	})
	if errors.Is(err, executionstorage.ErrFrozenHistoricalMRArchive) {
		return zero, errors.Join(ErrMySQLMongoHistoricalMRMetricsUnavailable, err)
	}
	if err != nil {
		return zero, err
	}
	metrics := MySQLMongoHistoricalMRMetrics{
		Scope: report.Scope, ProjectID: stage.ProjectID, SourceSHA256: stage.SourceSHA256,
		From: report.From, To: report.To, Grain: report.Grain, TimeZone: report.TimeZone, IssueCount: report.IssueCount,
		Archive: MySQLMongoHistoricalMRArchive{
			BatchID: stage.BatchID, SourceIdentitySHA256: stage.SourceIdentitySHA256, TargetIdentitySHA256: stage.TargetIdentitySHA256,
			MRHistoryVersion: stage.MRHistoryVersion, MRHistoryRowCount: stage.MRHistoryRowCount,
			IssueRosterVersion: stage.IssueRosterVersion, IssueRosterRowCount: stage.IssueRosterRowCount,
		},
		MergedMRs: report.MergedMRs, MergedMRsMissingTime: report.MergedMRsMissingTime, Trend: report.Trend,
	}
	return metrics, nil
}
