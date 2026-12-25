// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"
)

var errScyllaReportCutoverDecided = errors.New("ScyllaDB report cutover requires an undecided offline candidate")

// MySQLScyllaReportCutoverPreflight commits to the frozen source rows,
// historical Insight census and independent candidate readback that a
// subsequent cutover must recheck. It grants no runtime authority.
type MySQLScyllaReportCutoverPreflight struct {
	Kind                   string                   `json:"kind"`
	Version                int                      `json:"version"`
	Intent                 MySQLScyllaHandoffIntent `json:"intent"`
	InsightCoverageSHA256  string                   `json:"insightCoverageSha256"`
	OriginalSQLSHA256      string                   `json:"originalSqlSha256"`
	OriginalDeliverySHA256 string                   `json:"originalDeliverySha256,omitempty"`
	TargetWriteAuthorized  bool                     `json:"targetWriteAuthorized"`
}

func VerifyMySQLScyllaReportCutoverPreflight(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaHandoffIntent, approved MySQLScyllaFrozenInsightVerification, openSource func(context.Context) (*sql.DB, error),
) (MySQLScyllaReportCutoverPreflight, error) {
	var receipt MySQLScyllaReportCutoverPreflight
	err := withMySQLScyllaReportCutoverPreflight(ctx, candidate, readerPassword, intent, approved, openSource,
		func(_ *mySQLScyllaTarget, proof MySQLScyllaReportCutoverPreflight, _ func(context.Context) error) error {
			receipt = proof
			return nil
		})
	if err != nil {
		return MySQLScyllaReportCutoverPreflight{}, err
	}
	return receipt, nil
}

func withMySQLScyllaReportCutoverPreflight(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaHandoffIntent, approved MySQLScyllaFrozenInsightVerification, openSource func(context.Context) (*sql.DB, error),
	consume func(*mySQLScyllaTarget, MySQLScyllaReportCutoverPreflight, func(context.Context) error) error,
) error {
	if err := intent.validateCandidate(candidate); err != nil {
		return err
	}
	stageSHA, err := hashMySQLScyllaReport(approved.Stage)
	if err != nil || !approved.valid() || approved.Stage.MySQLScyllaProjectMigration != intent.Stage ||
		stageSHA != intent.VerifiedStageSHA256 || openSource == nil {
		return errors.New("ScyllaDB report cutover preflight requires the exact verified stage and approved original Insight coverage")
	}
	coverageSHA, err := hashMySQLScyllaReport(approved)
	if err != nil {
		return err
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, intent.Stage.TargetIdentitySHA256)
	if err != nil {
		return err
	}
	defer target.close()
	if err := target.requireUndecidedReportCutover(ctx, &intent); err != nil {
		return err
	}
	source, err := openSource(ctx)
	if err != nil {
		return err
	}
	if source == nil {
		return errors.New("ScyllaDB report cutover preflight requires the original pinned MySQL reader")
	}
	defer source.Close()
	return executionstorage.WithScyllaReportCutoverBaseline(ctx, source, intent.sourceBinding(), MySQLScyllaReportExportHistory(true),
		approved.Coverage, func(snapshot executionstorage.MySQLMongoProjectSnapshot, originalSQLSHA string, checkSource func(context.Context) error) error {
			if err := target.verifyOfflineHandoffProjection(ctx, intent, snapshot, checkSource); err != nil {
				return err
			}
			if err := target.requireEmptyNativeInsight(ctx); err != nil {
				return err
			}
			if err := target.requireUndecidedReportCutover(ctx, &intent); err != nil {
				return err
			}
			if err := checkSource(ctx); err != nil {
				return err
			}
			receipt := MySQLScyllaReportCutoverPreflight{Kind: "mysql-scylladb-report-cutover-preflight", Version: 1, Intent: intent,
				InsightCoverageSHA256: coverageSHA, OriginalSQLSHA256: originalSQLSHA, OriginalDeliverySHA256: snapshot.OriginalDeliverySHA}
			return consume(target, receipt, checkSource)
		})
}

func (target *mySQLScyllaTarget) requireUndecidedReportCutover(ctx context.Context, intent *MySQLScyllaHandoffIntent) error {
	decision, err := target.checkHandoff(ctx, intent, "")
	if err != nil {
		return err
	}
	if decision.Kind != "" {
		return errScyllaReportCutoverDecided
	}
	return nil
}
