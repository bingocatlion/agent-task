// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"
)

// SealMySQLScyllaReportReverseSource seals the fully settled native snapshot
// only after proving the report baseline and the complete typed projection.
func SealMySQLScyllaReportReverseSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization string,
) (MySQLScyllaReverseSourceReceipt, error) {
	var sealed MySQLScyllaReverseSourceReceipt
	err := withMySQLScyllaReportReverseSource(ctx, candidate, readerPassword, mysql, intent, authorization,
		func(target *mySQLScyllaTarget, _ string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
			checkSource func(context.Context) error,
		) error {
			format := executionstorage.ScyllaMySQLReverseReportFormat
			project := func(ctx context.Context, prospective MySQLScyllaReverseSourceReceipt) error {
				digest, err := hashMySQLScyllaReport(prospective)
				if err != nil {
					return err
				}
				_, err = target.collectScyllaReverseRowsForFormat(ctx, prospective, digest, original, baseline, format)
				return err
			}
			var err error
			sealed, err = target.sealOrVerifyReverseSourceWithPreflight(ctx, intent, authorization, "", format, checkSource, project)
			return err
		})
	if err != nil {
		return MySQLScyllaReverseSourceReceipt{}, err
	}
	return sealed, nil
}

func VerifyMySQLScyllaReportReverseSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, sealSHA256 string,
) (MySQLScyllaReverseSourceReceipt, error) {
	if !validMySQLHistorySHA256(sealSHA256) {
		return MySQLScyllaReverseSourceReceipt{}, errors.New("ScyllaDB report reverse requires the exact seal SHA-256")
	}
	var receipt MySQLScyllaReverseSourceReceipt
	err := withMySQLScyllaReportReverseSource(ctx, candidate, readerPassword, mysql, intent, authorization,
		func(target *mySQLScyllaTarget, _ string, _ executionstorage.MySQLMongoProjectSnapshot, _ []executionstorage.MySQLReverseStageRow,
			checkSource func(context.Context) error,
		) error {
			var err error
			receipt, err = target.sealOrVerifyReverseSource(ctx, intent, authorization, sealSHA256, false, checkSource)
			return err
		})
	if err != nil {
		return MySQLScyllaReverseSourceReceipt{}, err
	}
	return receipt, nil
}

func PlanScyllaMySQLReportReverse(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, sealSHA256 string,
) (ScyllaMySQLReversePlan, error) {
	return PlanScyllaMySQLReportReverseForFormat(ctx, candidate, readerPassword, mysql, intent, authorization, sealSHA256, executionstorage.ScyllaMySQLReverseReportFormat)
}

func PlanScyllaMySQLReportReverseForFormat(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, sealSHA256 string, format int,
) (ScyllaMySQLReversePlan, error) {
	var plan ScyllaMySQLReversePlan
	err := withScyllaMySQLReportReverseRows(ctx, candidate, readerPassword, mysql, intent, authorization, sealSHA256, format,
		func(_ string, rows ScyllaMySQLReverseRows, recheck func(context.Context) error) error {
			plan = rows.Plan
			return recheck(ctx)
		})
	if err != nil {
		return ScyllaMySQLReversePlan{}, err
	}
	return plan, nil
}

func withScyllaMySQLReportReverseRows(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, sealSHA256 string, format int,
	consume func(string, ScyllaMySQLReverseRows, func(context.Context) error) error,
) error {
	if !executionstorage.IsScyllaMySQLReverseReportFormat(format) {
		return errors.New("unsupported ScyllaDB report reverse plan format")
	}
	if !validMySQLHistorySHA256(sealSHA256) {
		return errors.New("ScyllaDB report reverse requires the exact seal SHA-256")
	}
	target, err := openScyllaReportReverseTarget(ctx, candidate, readerPassword, intent)
	if err != nil {
		return err
	}
	defer target.close()
	return target.withReportReverseRows(ctx, mysql, intent, authorization, sealSHA256, format, consume)
}

func (target *mySQLScyllaTarget) withReportReverseRows(ctx context.Context, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, sealSHA256 string, format int,
	consume func(string, ScyllaMySQLReverseRows, func(context.Context) error) error,
) error {
	return target.withReportReverseSource(ctx, mysql, intent, authorization,
		func(originalUUID string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
			checkSource func(context.Context) error) error {
			fence, err := target.sealOrVerifyReverseSource(ctx, intent, authorization, sealSHA256, false, checkSource)
			if err != nil {
				return err
			}
			rows, err := target.collectScyllaReverseRows(ctx, fence, sealSHA256, original, baseline)
			if err != nil {
				return err
			}
			if format == executionstorage.ScyllaMySQLReverseInsightFormat {
				if err := rows.projectOriginalInsight(fence, original, target.reportReverse.Insight); err != nil {
					return err
				}
			}
			return consume(originalUUID, rows, func(ctx context.Context) error {
				_, err := target.sealOrVerifyReverseSource(ctx, intent, authorization, sealSHA256, false, checkSource)
				return err
			})
		})
}

func (rows *ScyllaMySQLReverseRows) projectOriginalInsight(fence MySQLScyllaReverseSourceReceipt, original executionstorage.MySQLMongoProjectSnapshot,
	approved executionstorage.MySQLMongoFrozenInsightCoverage,
) error {
	insight, err := executionstorage.ProjectScyllaMySQLReverseInsightRows(original, approved, original.OriginalInsightRoster)
	if err != nil {
		return err
	}
	plan := &rows.Plan
	plan.Version, plan.Format = executionstorage.ScyllaMySQLReverseInsightFormat, executionstorage.ScyllaMySQLReverseInsightDigestFormat
	source := intentCandidateSourceProof(fence.Handoff, plan.Keyspace, plan.AuthorizationSHA256, plan.FenceSHA256, "", plan.NativeEvidenceSHA256)
	source.Format = plan.Version
	plan.SourceSHA256, plan.MySQLRows, rows.MySQLRows, err = executionstorage.BindScyllaMySQLReportReverseRows(source,
		plan.NativeSnapshotSHA256, plan.OriginalSQLSHA256, plan.ReportApprovalSHA256, append(rows.MySQLRows, insight...))
	return err
}

func withMySQLScyllaReportReverseSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization string,
	consume func(*mySQLScyllaTarget, string, executionstorage.MySQLMongoProjectSnapshot, []executionstorage.MySQLReverseStageRow, func(context.Context) error) error,
) error {
	target, err := openScyllaReportReverseTarget(ctx, candidate, readerPassword, intent)
	if err != nil {
		return err
	}
	defer target.close()
	return target.withReportReverseSource(ctx, mysql, intent, authorization,
		func(uuid string, snapshot executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow, checkSource func(context.Context) error) error {
			return consume(target, uuid, snapshot, baseline, checkSource)
		})
}

func openScyllaReportReverseTarget(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaHandoffIntent,
) (*mySQLScyllaTarget, error) {
	if err := intent.validateCandidate(candidate); err != nil {
		return nil, err
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, intent.Stage.TargetIdentitySHA256)
	if err == nil {
		target.handoff = &mySQLScyllaHandoffRoles{runtime: intent.RuntimeRole, retiredRuntime: true}
	}
	return target, err
}

func (target *mySQLScyllaTarget) withReportReverseSource(ctx context.Context, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization string,
	consume func(string, executionstorage.MySQLMongoProjectSnapshot, []executionstorage.MySQLReverseStageRow, func(context.Context) error) error,
) error {
	if mysql == nil {
		return errors.New("ScyllaDB report reverse requires the exact report handoff and frozen original MySQL")
	}
	stage, _, authority, err := target.readApprovedReportHandoff(ctx, intent, authorization)
	if err != nil {
		return err
	}
	target.reportReverse = &authority
	return executionstorage.WithScyllaReportReverseBaseline(ctx, mysql, intent.sourceBinding(), MySQLScyllaReportExportHistory(true), authority.Insight,
		func(originalUUID string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow, originalSQLSHA string,
			checkSource func(context.Context) error,
		) error {
			preflight := authority.Approval.Preflight
			if original.Plan.Version != stage.Version || original.Plan.Counts != stage.Counts ||
				originalSQLSHA != preflight.OriginalSQLSHA256 || original.OriginalDeliverySHA != preflight.OriginalDeliverySHA256 {
				return errors.New("ScyllaDB report reverse differs from the approved original SQL baseline")
			}
			return consume(originalUUID, original, baseline, checkSource)
		})
}

// A published proof and its terminal approval remain readable during normal
// execution. Verification here is limited to the original immutable archive.
func (target *mySQLScyllaTarget) readApprovedReportHandoff(ctx context.Context, intent MySQLScyllaHandoffIntent, authorization string,
) (MySQLScyllaProjectReceipt, []executionstorage.MySQLMongoProofRow, MySQLScyllaReportAuthority, error) {
	var stage MySQLScyllaProjectReceipt
	var authority MySQLScyllaReportAuthority
	if !intent.Stage.ReportHistory || !validMySQLHistorySHA256(authorization) {
		return stage, nil, authority, errors.New("ScyllaDB report reverse requires the exact report handoff and frozen original MySQL")
	}
	decision, err := target.readHandoff(ctx)
	if err != nil {
		return stage, nil, authority, err
	}
	digest, err := hashMySQLScyllaReport(decision)
	if err != nil || digest != authorization || decision.Intent != intent || decision.ReportCutover == nil {
		return stage, nil, authority, errors.New("ScyllaDB report reverse differs from its exact terminal authorization")
	}
	stage, rows, _, err := target.checkStageReceipt(ctx, intent)
	if err != nil {
		return stage, nil, authority, err
	}
	if err := target.checkReportHandoffProof(ctx, stage, *decision.ReportCutover); err != nil {
		return MySQLScyllaProjectReceipt{}, nil, authority, err
	}
	return stage, rows, *decision.ReportCutover, nil
}
