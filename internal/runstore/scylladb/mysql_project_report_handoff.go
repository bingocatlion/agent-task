// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"agentflow/internal/executionstorage"
)

// MySQLScyllaReportAuthority binds the approved source census and reversible
// baseline to the terminal decision for a dedicated execution Worker.
type MySQLScyllaReportAuthority struct {
	ApprovalSHA256 string                                           `json:"approvalSha256"`
	Approval       MySQLScyllaReportCutoverApproval                 `json:"approval"`
	Insight        executionstorage.MySQLMongoFrozenInsightCoverage `json:"insight"`
}

func (receipt MySQLScyllaHandoffReceipt) validDecision() bool {
	if receipt.Kind != mySQLHandoffKind || receipt.Scope != mySQLHandoffScope || receipt.DecidedAt.IsZero() ||
		(receipt.State != "authorized" && receipt.State != "aborted") || receipt.RuntimeWriterAuthorized != (receipt.State == "authorized") {
		return false
	}
	if receipt.Version == 1 {
		return receipt.ReportCutover == nil && receipt.Intent.validateDecision(receipt.State) == nil
	}
	binding := receipt.ReportCutover
	if receipt.Version != 2 || !receipt.RuntimeWriterAuthorized || !receipt.Intent.Stage.ReportHistory || binding == nil {
		return false
	}
	approval := binding.Approval
	preflight := approval.Preflight
	if approval.Kind != mySQLScyllaReportApprovalKind || approval.Version != 1 || approval.TargetWriteAuthorized ||
		approval.ApprovedAt.IsZero() || receipt.DecidedAt.Before(approval.ApprovedAt) ||
		preflight.Kind != "mysql-scylladb-report-cutover-preflight" || preflight.Version != 1 ||
		preflight.Intent != receipt.Intent || preflight.TargetWriteAuthorized ||
		!validMySQLHistorySHA256(preflight.OriginalSQLSHA256) || !validMySQLHistorySHA256(preflight.InsightCoverageSHA256) ||
		(preflight.OriginalDeliverySHA256 != "" && !validMySQLHistorySHA256(preflight.OriginalDeliverySHA256)) ||
		binding.Insight.SourceCount < 0 || binding.Insight.ExecutionCount < 0 || !validMySQLHistorySHA256(binding.Insight.SourceRosterSHA) {
		return false
	}
	approvalSHA, approvalErr := hashMySQLScyllaReport(approval)
	preflightSHA, preflightErr := hashMySQLScyllaReport(preflight)
	return approvalErr == nil && preflightErr == nil && approvalSHA == binding.ApprovalSHA256 && preflightSHA == approval.ApprovedPreflightSHA256
}

// AuthorizeMySQLScyllaReportHandoff records a single terminal decision while
// the frozen source and its approval remain unchanged and mutually exclusive
// with abort. The DBA provisions the separate Worker role after authorization.
func AuthorizeMySQLScyllaReportHandoff(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaHandoffIntent, coverage MySQLScyllaFrozenInsightVerification, approvalSHA string,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLScyllaHandoffReceipt, error) {
	var receipt MySQLScyllaHandoffReceipt
	if !validMySQLHistorySHA256(approvalSHA) {
		return receipt, errors.New("ScyllaDB report handoff requires the exact approval SHA-256")
	}
	err := withMySQLScyllaReportCutoverPreflight(ctx, candidate, readerPassword, intent, coverage, openSource,
		func(target *mySQLScyllaTarget, preflight MySQLScyllaReportCutoverPreflight, checkSource func(context.Context) error) error {
			digest, err := hashMySQLScyllaReport(preflight)
			if err != nil {
				return err
			}
			approval, err := target.readReportCutoverApproval(ctx, preflight, digest)
			if err != nil {
				return err
			}
			approvedSHA, err := hashMySQLScyllaReport(approval)
			if err != nil || approval.Kind == "" || approvedSHA != approvalSHA {
				return errors.New("ScyllaDB report handoff approval differs from the authorized SHA-256")
			}
			if err := checkSource(ctx); err != nil {
				return err
			}
			authority := &MySQLScyllaReportAuthority{ApprovalSHA256: approvalSHA, Approval: approval, Insight: coverage.Coverage}
			receipt, err = target.publishHandoff(ctx, MySQLScyllaHandoffReceipt{Kind: mySQLHandoffKind, Version: 2, Scope: mySQLHandoffScope,
				State: "authorized", Intent: intent, DecidedAt: time.Now().UTC().Truncate(time.Millisecond),
				RuntimeWriterAuthorized: true, ReportCutover: authority})
			return err
		})
	if errors.Is(err, errScyllaReportCutoverDecided) {
		// A racing authorizer can win before our source lock. Verify only
		// the same durable authorization and keep abort terminal.
		receipt, err = VerifyMySQLScyllaHandoff(ctx, candidate, readerPassword, intent)
		if err == nil && (receipt.ReportCutover == nil || receipt.ReportCutover.ApprovalSHA256 != approvalSHA ||
			receipt.ReportCutover.Insight != coverage.Coverage) {
			err = errors.New("ScyllaDB report handoff already has a different terminal decision")
		}
	}
	if err != nil {
		return MySQLScyllaHandoffReceipt{}, err
	}
	return receipt, nil
}

func (target *mySQLScyllaTarget) checkReportHandoffProof(ctx context.Context, stage MySQLScyllaProjectReceipt,
	binding MySQLScyllaReportAuthority,
) error {
	preflight := binding.Approval.Preflight
	coverage := MySQLScyllaFrozenInsightVerification{Kind: frozenScyllaInsightCoverageKind, Version: 1,
		Stage: stage, Coverage: binding.Insight}
	coverageSHA, err := hashMySQLScyllaReport(coverage)
	if err != nil || !coverage.valid() || coverageSHA != preflight.InsightCoverageSHA256 {
		return errors.New("ScyllaDB report handoff differs from the independently approved Insight coverage")
	}
	stored, err := target.readReportCutoverApproval(ctx, preflight, binding.Approval.ApprovedPreflightSHA256)
	if err != nil {
		return err
	}
	if stored != binding.Approval {
		return errors.New("ScyllaDB report handoff differs from the persisted cutover approval")
	}
	return nil
}
