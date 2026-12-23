// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// HistoricalMRReportsRepo exposes only a handoff's original, scoped ledger.
// The process connects using the existing independent read-only verifier.
type HistoricalMRReportsRepo struct {
	target           mongoMigrationTarget
	handoff          MySQLMongoHandoffIntent
	authorizationSHA string
}

func OpenHistoricalMRReports(ctx context.Context, db *mongo.Database, intent MySQLMongoRuntimeIntent) (*HistoricalMRReportsRepo, *AccountsRepo, error) {
	if db == nil {
		return nil, nil, errors.New("historical MR reports require the exact authorized candidate")
	}
	if err := intent.Validate(); err != nil {
		return nil, nil, err
	}
	db = executionDatabase(db)
	if db.Name() == intent.JournalDatabase {
		return nil, nil, errors.New("historical MR reports require separate execution and journal databases")
	}
	journal := executionDatabase(db.Client().Database(intent.JournalDatabase)).Collection(mysqlMongoJournal)
	receipt, err := readMySQLMongoHandoff(ctx, journal)
	if err != nil {
		return nil, nil, err
	}
	candidate := receipt.Intent.Candidate
	if !receipt.RuntimeWriterAuthorized || candidate.Database != db.Name() ||
		candidate.JournalDatabase != intent.JournalDatabase || candidate.IdentitySHA256 != intent.CandidateIdentitySHA256 {
		return nil, nil, errors.New("historical MR reports require the exact authorized candidate")
	}
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, candidate.Reader, func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoPrivilege(candidate, resource, action, false)
	})
	if err != nil {
		return nil, nil, err
	}
	reports := &HistoricalMRReportsRepo{target: target, handoff: receipt.Intent, authorizationSHA: intent.AuthorizationSHA256}
	if _, err := transaction(ctx, db.Client(), reports.readStage); err != nil {
		return nil, nil, err
	}
	if err := checkMySQLMongoDecisionIsolation(ctx, db, receipt, false); err != nil {
		return nil, nil, err
	}
	return reports, &AccountsRepo{db: db}, nil
}

func (r *HistoricalMRReportsRepo) readStage(ctx context.Context) (mysqlMongoVerifiedStage, error) {
	var zero mysqlMongoVerifiedStage
	if err := rejectMySQLMongoReverseFence(ctx, r.target.execution); err != nil {
		return zero, err
	}
	decision, stage, err := readExactMySQLMongoHandoffWithStage(ctx, r.target, r.handoff, "authorized")
	if err != nil {
		return zero, err
	}
	digest, err := hashMySQLMongoReport(decision)
	if err != nil || !decision.RuntimeWriterAuthorized || digest != r.authorizationSHA {
		return zero, errors.New("historical MR reports require the exact authorization receipt SHA-256")
	}
	if stage.MRHistoryVersion != executionstorage.MySQLMongoMRRepositoryAnchorsVersion ||
		stage.IssueRosterVersion != executionstorage.MySQLMongoIssueRosterVersion {
		return zero, ErrMySQLMongoHistoricalMRMetricsUnavailable
	}
	// The nonempty handoff's authorized BSON digest already guards this
	// footprint. An empty archive has no repository digest in its receipt.
	if stage.MRHistoryRowCount == 0 {
		if err := verifyMySQLMongoMRRepositoryAnchors(ctx, r.target.execution, stage.proof.history); err != nil {
			return zero, err
		}
	}
	return stage, nil
}

func (r *HistoricalMRReportsRepo) HistoricalMRReport(ctx context.Context, projectID string, filter domain.AnalyticsFilter,
	actor projectstore.BusinessReportActor,
) (domain.BusinessHistoricalMRReport, error) {
	var zero domain.BusinessHistoricalMRReport
	if projectID == "" || projectID != r.handoff.Stage.ProjectID {
		return zero, apperr.New(apperr.Forbidden, "未授权查看该项目的历史汇总")
	}
	db := r.target.execution
	result, err := transaction(ctx, db.Client(), func(tx context.Context) (domain.BusinessHistoricalMRReport, error) {
		if err := historicalReportProjectAccess(tx, db, projectID, actor); err != nil {
			return zero, err
		}
		stage, err := r.readStage(tx)
		if err != nil {
			return zero, unavailableBusinessReportHistory()
		}
		metrics, err := projectMySQLMongoHistoricalMRMetrics(stage, MySQLMongoHistoricalMRWindow{
			From: filter.From, To: filter.To, Grain: filter.Grain, TimeZone: filter.TimeZone,
		})
		if err != nil {
			return zero, unavailableBusinessReportHistory()
		}
		return domain.BusinessHistoricalMRReport{
			Scope: metrics.Scope, ProjectID: metrics.ProjectID, From: metrics.From, To: metrics.To, Grain: metrics.Grain,
			TimeZone: metrics.TimeZone, IssueCount: metrics.IssueCount, MergedMRs: metrics.MergedMRs,
			MergedMRsMissingTime: metrics.MergedMRsMissingTime, Trend: metrics.Trend,
		}, nil
	})
	if err != nil {
		return zero, err
	}
	// Physical catalog identities cannot be read inside the transaction.
	// Refuse output if the candidate or journal was recreated since startup.
	candidate := r.handoff.Candidate
	if identity, err := IdentifyMySQLMongoCandidate(ctx, db, candidate.JournalDatabase); err != nil || identity != candidate.IdentitySHA256 {
		return zero, unavailableBusinessReportHistory()
	}
	return result, nil
}

func historicalReportProjectAccess(ctx context.Context, db *mongo.Database, projectID string, actor projectstore.BusinessReportActor) error {
	delivery := DeliveryRepo{db: db}
	admin, err := delivery.businessReportActorAuthority(ctx, actor)
	if err != nil {
		return err
	}
	if _, _, err := delivery.deliveryScope(ctx, []string{projectID}, actor.UserID, admin); err != nil {
		if errors.Is(err, errBusinessReportScopeChanged) {
			return apperr.New(apperr.Forbidden, "未授权查看该项目的历史汇总")
		}
		return unavailableBusinessReportHistory()
	}
	return nil
}
