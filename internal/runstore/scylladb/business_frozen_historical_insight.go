// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

const frozenScyllaInsightCoverageKind = "mysql-scylladb-frozen-insight-coverage"

// MySQLScyllaFrozenInsightVerification binds the complete original source
// roster and execution count to an independently verified offline stage.
type MySQLScyllaFrozenInsightVerification struct {
	Kind                  string                                           `json:"kind"`
	Version               int                                              `json:"version"`
	Stage                 MySQLScyllaProjectReceipt                        `json:"stage"`
	Coverage              executionstorage.MySQLMongoFrozenInsightCoverage `json:"coverage"`
	TargetWriteAuthorized bool                                             `json:"targetWriteAuthorized"`
}

func (receipt MySQLScyllaFrozenInsightVerification) valid() bool {
	return receipt.Kind == frozenScyllaInsightCoverageKind && receipt.Version == 1 && !receipt.TargetWriteAuthorized &&
		receipt.Stage.ReportHistory && !receipt.Stage.TargetWriteAuthorized && receipt.Coverage.SourceCount >= 0 &&
		receipt.Coverage.ExecutionCount == receipt.Stage.Counts.InsightHistoryRows &&
		validMySQLHistorySHA256(receipt.Coverage.SourceRosterSHA)
}

func VerifyMySQLScyllaFrozenInsightCoverage(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaProjectMigration, openSource func(context.Context) (*sql.DB, error),
) (MySQLScyllaFrozenInsightVerification, error) {
	var zero MySQLScyllaFrozenInsightVerification
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if !intent.ReportHistory || openSource == nil {
		return zero, errors.New("ScyllaDB frozen Insight coverage requires an archived stage and the original MySQL reader")
	}
	target, err := openMySQLScyllaTarget(ctx, candidate, intent.TargetIdentitySHA256, readerPassword, false)
	if err != nil {
		return zero, err
	}
	defer target.close()
	var result MySQLScyllaFrozenInsightVerification
	err = withScyllaFrozenReportSource(ctx, openSource, intent, true,
		func(snapshot executionstorage.MySQLMongoProjectSnapshot, coverage executionstorage.MySQLMongoFrozenInsightCoverage) error {
			stage, _, err := target.readFrozenReportArchive(ctx, intent, snapshot.Plan)
			if err != nil {
				return err
			}
			if err := target.requireEmptyNativeInsight(ctx); err != nil {
				return err
			}
			result = MySQLScyllaFrozenInsightVerification{Kind: frozenScyllaInsightCoverageKind, Version: 1, Stage: stage, Coverage: coverage}
			if !result.valid() {
				return errors.New("ScyllaDB frozen Insight coverage differs from the verified source archive")
			}
			return nil
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (r *FrozenHistoricalReportsRepo) HistoricalInsightReport(ctx context.Context, projectID string, filter domain.AnalyticsFilter,
	actor projectstore.BusinessReportActor,
) (domain.BusinessHistoricalInsightReport, error) {
	var zero domain.BusinessHistoricalInsightReport
	if projectID != r.approved.ProjectID {
		return zero, errBusinessReportDenied
	}
	if r.insight == nil {
		return zero, errors.New("ScyllaDB historical Insight report requires approved source coverage")
	}
	var report domain.BusinessHistoricalInsightReport
	err := r.withArchive(ctx, true, func(history executionstorage.MySQLMongoProjectHistory, snapshot executionstorage.MySQLMongoProjectSnapshot) error {
		if err := r.checkAccess(ctx, projectID, actor, snapshot); err != nil {
			return err
		}
		var err error
		report, err = executionstorage.ProjectFrozenInsightReport(projectID, filter, history.Insight, r.insight.Coverage)
		return err
	})
	if err != nil {
		return zero, err
	}
	return report, nil
}

func withScyllaFrozenReportSource(ctx context.Context, openSource func(context.Context) (*sql.DB, error),
	intent MySQLScyllaProjectMigration, insight bool,
	consume func(executionstorage.MySQLMongoProjectSnapshot, executionstorage.MySQLMongoFrozenInsightCoverage) error,
) error {
	source, err := openSource(ctx)
	if err != nil {
		return err
	}
	if source == nil {
		return errors.New("ScyllaDB historical report requires the original frozen MySQL source")
	}
	defer source.Close()
	history := MySQLScyllaReportExportHistory(true)
	read := func(snapshot executionstorage.MySQLMongoProjectSnapshot, coverage executionstorage.MySQLMongoFrozenInsightCoverage,
		checkSource func(context.Context) error,
	) error {
		if err := consume(snapshot, coverage); err != nil {
			return err
		}
		return checkSource(ctx)
	}
	if insight {
		return executionstorage.WithFrozenMySQLInsightArchive(ctx, source, intent.ProjectID, intent.SourceIdentitySHA256,
			intent.SourceSHA256, history, read)
	}
	return executionstorage.WithFrozenMySQLMongoProjectExportWithHistory(ctx, source, intent.ProjectID, intent.SourceIdentitySHA256,
		intent.SourceSHA256, history, func(snapshot executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error) error {
			return read(snapshot, executionstorage.MySQLMongoFrozenInsightCoverage{}, checkSource)
		})
}

func (target *mySQLScyllaTarget) readFrozenReportArchive(ctx context.Context, intent MySQLScyllaProjectMigration,
	plan executionstorage.MySQLMongoProjectExportPlan,
) (MySQLScyllaProjectReceipt, executionstorage.MySQLMongoProjectHistory, error) {
	var zero executionstorage.MySQLMongoProjectHistory
	receipt, proof, err := target.verifyPublishedWithProof(ctx, intent)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, zero, err
	}
	if receipt.Kind == "" || receipt.Version != plan.Version || receipt.Counts != plan.Counts {
		return MySQLScyllaProjectReceipt{}, zero, errors.New("ScyllaDB historical report stage differs from the frozen source")
	}
	if decision, err := target.readHandoff(ctx); err != nil || decision.Kind != "" {
		return MySQLScyllaProjectReceipt{}, zero, errors.New("ScyllaDB frozen historical report requires an undecided offline archive")
	}
	history, err := receipt.readReportHistory(proof)
	return receipt, history, err
}

func (target *mySQLScyllaTarget) requireEmptyNativeInsight(ctx context.Context) error {
	keyspace := target.candidate.Administrator.Keyspace
	var id gocql.UUID
	err := target.admin.QueryWithContext(ctx, "SELECT id FROM system_schema.tables WHERE keyspace_name=? AND table_name=?",
		keyspace, insightSourceTable).Scan(&id)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil // The earlier offline catalog has no native Insight authority.
	}
	if err != nil {
		return err
	}
	var source string
	err = target.runs.query(ctx, "SELECT source_id FROM "+qualifiedTable(keyspace, insightSourceTable)+" LIMIT 1").
		Consistency(gocql.LocalQuorum).Scan(&source)
	if !errors.Is(err, gocql.ErrNotFound) {
		return errors.New("ScyllaDB frozen Insight coverage requires empty native source and execution authority")
	}
	return nil
}
