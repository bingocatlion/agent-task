// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"
)

// MySQLScyllaFrozenInsightReplayEvidence fixes the original side of a future
// alias proposal. The receipt carries identities and fact digests only.
type MySQLScyllaFrozenInsightReplayEvidence struct {
	Kind    string `json:"kind"`
	Version int    `json:"version"`
	MySQLScyllaProjectMigration
	ApprovedCoverageSHA256 string                                            `json:"approvedCoverageSha256"`
	Coverage               executionstorage.MySQLMongoFrozenInsightCoverage  `json:"coverage"`
	Sources                []executionstorage.MySQLMongoFrozenInsightSource  `json:"sources"`
	Executions             []executionstorage.FrozenInsightExecutionIdentity `json:"executions"`
	TargetWriteAuthorized  bool                                              `json:"targetWriteAuthorized"`
}

// ExportMySQLScyllaFrozenInsightReplayEvidence rechecks the original and
// candidate before exposing identities behind an approved coverage receipt.
func ExportMySQLScyllaFrozenInsightReplayEvidence(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaProjectMigration, approved MySQLScyllaFrozenInsightVerification, approvedSHA string,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLScyllaFrozenInsightReplayEvidence, error) {
	var zero MySQLScyllaFrozenInsightReplayEvidence
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if !approved.valid() || approved.Stage.MySQLScyllaProjectMigration != intent || openSource == nil {
		return zero, errors.New("ScyllaDB Insight replay evidence requires independently approved coverage for the exact archived stage")
	}
	digest, err := hashMySQLScyllaReport(approved)
	if err != nil || digest != approvedSHA {
		return zero, errors.New("ScyllaDB Insight replay evidence differs from the approved coverage SHA-256")
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, intent.TargetIdentitySHA256)
	if err != nil {
		return zero, err
	}
	defer target.close()
	if err := target.requireUndecidedReportCutover(ctx, nil); err != nil {
		return zero, err
	}
	source, err := openSource(ctx)
	if err != nil {
		return zero, err
	}
	if source == nil {
		return zero, errors.New("ScyllaDB Insight replay evidence requires the original frozen MySQL reader")
	}
	defer source.Close()
	var result MySQLScyllaFrozenInsightReplayEvidence
	err = executionstorage.WithFrozenMySQLMongoInsightCoverage(ctx, source, intent.ProjectID, intent.SourceIdentitySHA256,
		intent.SourceSHA256, MySQLScyllaReportExportHistory(true), true,
		func(plan executionstorage.MySQLMongoProjectExportPlan, coverage executionstorage.MySQLMongoFrozenInsightCoverage,
			roster []executionstorage.MySQLMongoFrozenInsightSource, checkFence func(context.Context) error,
		) error {
			if coverage != approved.Coverage {
				return errors.New("ScyllaDB frozen Insight source roster differs from its approved coverage")
			}
			if err := target.checkDecisionOffline(ctx); err != nil {
				return err
			}
			stage, history, err := target.readFrozenReportArchive(ctx, intent, plan)
			if err != nil {
				return err
			}
			if stage != approved.Stage {
				return errors.New("ScyllaDB Insight replay evidence differs from the approved stage receipt")
			}
			if err := target.requireEmptyNativeInsight(ctx); err != nil {
				return err
			}
			identities, err := executionstorage.ProjectFrozenInsightExecutionIdentities(intent.ProjectID, roster, history.Insight, coverage, true)
			if err != nil {
				return err
			}
			if err := target.requireUndecidedReportCutover(ctx, nil); err != nil {
				return err
			}
			if err := checkFence(ctx); err != nil {
				return err
			}
			result = MySQLScyllaFrozenInsightReplayEvidence{Kind: "mysql-scylladb-frozen-insight-replay-evidence", Version: 1,
				MySQLScyllaProjectMigration: intent, ApprovedCoverageSHA256: approvedSHA, Coverage: coverage, Sources: roster, Executions: identities}
			return nil
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}
