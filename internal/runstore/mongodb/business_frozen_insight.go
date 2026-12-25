// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

const frozenInsightCoverageKind = "mysql-mongodb-frozen-insight-coverage"

// MySQLMongoFrozenInsightVerification is the independent pre-handoff
// authority. It exposes only identities already in the operator's stage and
// candidate intent, census counts, and the credential-free roster digest.
type MySQLMongoFrozenInsightVerification struct {
	Kind                  string                                           `json:"kind"`
	Version               int                                              `json:"version"`
	Candidate             MySQLMongoCandidate                              `json:"candidate"`
	Stage                 MySQLMongoProjectReceipt                         `json:"stage"`
	Coverage              executionstorage.MySQLMongoFrozenInsightCoverage `json:"coverage"`
	TargetWriteAuthorized bool                                             `json:"targetWriteAuthorized"`
}

type FrozenInsightReportsRepo struct {
	target     mongoMigrationTarget
	candidate  MySQLMongoCandidate
	intent     MySQLMongoProjectMigration
	openSource func(context.Context) (*sql.DB, error)
	approved   MySQLMongoFrozenInsightVerification
}

func VerifyMySQLMongoFrozenInsightCoverage(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoFrozenInsightVerification, error) {
	reports, err := openFrozenInsightReader(ctx, db, candidate, intent, openSource)
	if err != nil {
		return MySQLMongoFrozenInsightVerification{}, err
	}
	return reports.read(ctx, false, nil, nil)
}

func openFrozenInsightReader(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, openSource func(context.Context) (*sql.DB, error),
) (*FrozenInsightReportsRepo, error) {
	if err := intent.Validate(candidate); err != nil {
		return nil, err
	}
	if openSource == nil {
		return nil, errors.New("frozen Insight reporting requires the original MySQL reader")
	}
	target, err := openMySQLMongoCandidate(ctx, db, candidate, false)
	if err != nil {
		return nil, err
	}
	return &FrozenInsightReportsRepo{target: target, candidate: candidate, intent: intent, openSource: openSource}, nil
}

func OpenFrozenInsightReports(ctx context.Context, db *mongo.Database, approved MySQLMongoFrozenInsightVerification,
	openSource func(context.Context) (*sql.DB, error),
) (*FrozenInsightReportsRepo, *AccountsRepo, error) {
	if approved.Kind != frozenInsightCoverageKind || approved.Version != 1 || approved.TargetWriteAuthorized {
		return nil, nil, errors.New("frozen Insight reports require an independently approved preflight receipt")
	}
	r, err := openFrozenInsightReader(ctx, db, approved.Candidate, approved.Stage.MySQLMongoProjectMigration, openSource)
	if err != nil {
		return nil, nil, err
	}
	r.approved = approved
	if _, err := r.read(ctx, false, nil, nil); err != nil {
		return nil, nil, err
	}
	return r, &AccountsRepo{db: r.target.execution}, nil
}

func (r *FrozenInsightReportsRepo) readStage(ctx context.Context, authorize func(context.Context) error) (mysqlMongoVerifiedStage, error) {
	var zero mysqlMongoVerifiedStage
	if authorize != nil {
		if err := authorize(ctx); err != nil {
			return zero, err
		}
	}
	if err := checkMySQLMongoRuntimeStopped(ctx, r.target.execution); err != nil {
		return zero, err
	}
	if err := checkMySQLMongoRuntimeFence(ctx, r.target.execution, r.intent.TargetIdentitySHA256, r.candidate.JournalDatabase); err != nil {
		return zero, err
	}
	decision, err := readMySQLMongoHandoff(ctx, r.target.journal)
	if err != nil || decision.Kind != "" {
		return zero, errors.New("frozen Insight coverage requires a staged candidate before any handoff decision")
	}
	for _, name := range []string{insightSources, insightExecutions} {
		if err := requireEmptyMySQLMongoCollection(ctx, r.target.execution.Collection(name)); err != nil {
			return zero, errors.New("frozen Insight coverage requires empty native Insight sources and executions")
		}
	}
	stage, err := validateMySQLMongoProjectReceipt(ctx, r.target, r.intent, true)
	if err != nil {
		return zero, err
	}
	if stage.InsightHistoryVersion != executionstorage.MySQLMongoInsightHistoryVersion {
		return zero, errors.New("frozen Insight coverage requires the verified source execution archive")
	}
	return stage, nil
}

func (r *FrozenInsightReportsRepo) read(ctx context.Context, includeRoster bool, authorize func(context.Context) error,
	consume func(mysqlMongoVerifiedStage, executionstorage.MySQLMongoFrozenInsightCoverage, []executionstorage.MySQLMongoFrozenInsightSource) error,
) (MySQLMongoFrozenInsightVerification, error) {
	var zero MySQLMongoFrozenInsightVerification
	db := r.target.execution
	readStage := func(tx context.Context) (mysqlMongoVerifiedStage, error) {
		return r.readStage(tx, authorize)
	}
	stage, err := transaction(ctx, db.Client(), readStage)
	if err != nil {
		return zero, err
	}
	if err := checkMySQLMongoIsolation(ctx, db, r.candidate, nil, false); err != nil {
		return zero, err
	}
	source, err := r.openSource(ctx)
	if err != nil {
		return zero, err
	}
	if source == nil {
		return zero, errors.New("could not open the frozen Insight source")
	}
	defer source.Close()
	var result MySQLMongoFrozenInsightVerification
	err = executionstorage.WithFrozenMySQLMongoInsightCoverage(ctx, source, r.intent.ProjectID,
		r.intent.SourceIdentitySHA256, r.intent.SourceSHA256, stage.frozenSourceHistory(), includeRoster,
		func(plan executionstorage.MySQLMongoProjectExportPlan, coverage executionstorage.MySQLMongoFrozenInsightCoverage,
			roster []executionstorage.MySQLMongoFrozenInsightSource, checkFence func(context.Context) error,
		) error {
			current, err := transaction(ctx, db.Client(), readStage)
			if err != nil {
				return err
			}
			if current.MySQLMongoProjectReceipt != stage.MySQLMongoProjectReceipt || !current.matchesFrozenSourceHistory(plan) {
				return errors.New("frozen Insight stage changed under source verification")
			}
			identity, err := IdentifyMySQLMongoCandidate(ctx, db, r.candidate.JournalDatabase)
			if err != nil || identity != r.candidate.IdentitySHA256 {
				return errors.New("frozen Insight candidate identity changed")
			}
			result = MySQLMongoFrozenInsightVerification{Kind: frozenInsightCoverageKind, Version: 1, Candidate: r.candidate,
				Stage: current.MySQLMongoProjectReceipt, Coverage: coverage}
			if r.approved.Kind != "" && result != r.approved {
				return errors.New("frozen Insight proof differs from its independently approved coverage receipt")
			}
			if consume != nil {
				if err := consume(current, coverage, roster); err != nil {
					return err
				}
			}
			return checkFence(ctx)
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (r *FrozenInsightReportsRepo) HistoricalInsightReport(ctx context.Context, projectID string, filter domain.AnalyticsFilter,
	actor projectstore.BusinessReportActor,
) (domain.BusinessHistoricalInsightReport, error) {
	var zero domain.BusinessHistoricalInsightReport
	if projectID != r.intent.ProjectID || projectID == "" {
		return zero, apperr.New(apperr.Forbidden, "未授权查看该项目的历史汇总")
	}
	var out domain.BusinessHistoricalInsightReport
	_, err := r.read(ctx, false, func(tx context.Context) error {
		return historicalReportProjectAccess(tx, r.target.execution, projectID, actor)
	}, func(stage mysqlMongoVerifiedStage, coverage executionstorage.MySQLMongoFrozenInsightCoverage,
		_ []executionstorage.MySQLMongoFrozenInsightSource,
	) error {
		var err error
		out, err = executionstorage.ProjectFrozenInsightReport(projectID, filter, stage.proof.history.Insight, coverage)
		return err
	})
	if err != nil {
		if app, ok := apperr.As(err); ok && app.Kind == apperr.Forbidden {
			return zero, err
		}
		return zero, unavailableBusinessReportHistory()
	}
	return out, nil
}
