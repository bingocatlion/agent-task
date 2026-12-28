// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"io"

	"agentflow/internal/executionstorage"
)

// ProcessMySQLScyllaCutoverFamilyStage imports or verifies the native archive
// on a separate, offline candidate. The source and both frozen MySQL
// predecessors remain verified across the candidate's transaction.
func ProcessMySQLScyllaCutoverFamilyStage(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256 string, archive MySQLScyllaCutoverFamilyArchive, original, returned, destination *sql.DB,
	intent executionstorage.ScyllaMySQLFamilyReturnStageIntent, input io.Reader, pin string, abort bool,
) (executionstorage.ScyllaMySQLFamilyReturnStageReceipt, error) {
	return executionstorage.ProcessScyllaMySQLFamilyReturnStage(ctx, destination, intent, input, pin, abort,
		func(ctx context.Context, use func(executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error {
			_, err := withMySQLScyllaCutoverFamilyFence(ctx, candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
				nativeReportSHA256, familySHA256, intent.PlanSHA256, intent.ArchiveSHA256, intent.ProjectionSHA256, intent.FenceSHA256,
				archive, original, returned, use)
			return err
		})
}

// ProcessMySQLScyllaCutoverFamilyMaterialization reprojects the reviewed
// archive while holding the source fence, then restores, verifies or removes
// the exact typed MySQL family rows and their immutable lineage receipt.
func ProcessMySQLScyllaCutoverFamilyMaterialization(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256 string, archive MySQLScyllaCutoverFamilyArchive, original, returned, destination *sql.DB,
	intent executionstorage.ScyllaMySQLFamilyReturnStageIntent, stageSHA, appliedSHA string, action executionstorage.ScyllaMySQLFamilyMaterializationAction,
) (executionstorage.ScyllaMySQLFamilyMaterializationReceipt, error) {
	return executionstorage.ProcessScyllaMySQLFamilyMaterialization(ctx, destination, intent, stageSHA, appliedSHA, action,
		mySQLScyllaFamilyMaterializationSource(candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
			nativeReportSHA256, familySHA256, archive, original, returned, intent))
}

// ReadMySQLScyllaCutoverFamilyMaterialization checks ordinary repository reads
// while both engines still enforce the reviewed handoff fences.
func ReadMySQLScyllaCutoverFamilyMaterialization(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256 string, archive MySQLScyllaCutoverFamilyArchive, original, returned, destination *sql.DB,
	intent executionstorage.ScyllaMySQLFamilyReturnStageIntent, stageSHA, appliedSHA string, read executionstorage.ScyllaMySQLFamilyRepositoryReader,
) error {
	return executionstorage.WithVerifiedScyllaMySQLFamilyMaterialization(ctx, destination, intent, stageSHA, appliedSHA,
		mySQLScyllaFamilyMaterializationSource(candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
			nativeReportSHA256, familySHA256, archive, original, returned, intent), read)
}

func VerifyMySQLScyllaCutoverRetainedExecutionHistory(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256 string, archive MySQLScyllaCutoverFamilyArchive, original, returned, destination *sql.DB,
	intent executionstorage.ScyllaMySQLFamilyReturnStageIntent, stageSHA, appliedSHA string,
) (executionstorage.ScyllaMySQLRetainedExecutionHistoryReceipt, error) {
	return executionstorage.VerifyScyllaMySQLRetainedExecutionHistory(ctx, destination, intent, stageSHA, appliedSHA,
		mySQLScyllaFamilyMaterializationSource(candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
			nativeReportSHA256, familySHA256, archive, original, returned, intent))
}

func ProcessMySQLScyllaCutoverFamilyRuntimeAuthority(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256 string, archive MySQLScyllaCutoverFamilyArchive, original, returned, destination *sql.DB,
	intent executionstorage.ScyllaMySQLFamilyReturnStageIntent, stageSHA, appliedSHA string, runtime executionstorage.ScyllaMySQLFamilyRuntimeIntent, authorize bool,
) (executionstorage.ScyllaMySQLFamilyRuntimeAuthority, error) {
	return executionstorage.ProcessScyllaMySQLFamilyRuntimeAuthority(ctx, destination, intent, stageSHA, appliedSHA, runtime, authorize,
		mySQLScyllaFamilyMaterializationSource(candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
			nativeReportSHA256, familySHA256, archive, original, returned, intent))
}

func mySQLScyllaFamilyMaterializationSource(candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256 string, archive MySQLScyllaCutoverFamilyArchive, original, returned *sql.DB,
	intent executionstorage.ScyllaMySQLFamilyReturnStageIntent,
) executionstorage.ScyllaMySQLFamilyReturnSource {
	return func(ctx context.Context, use func(executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error {
		_, err := withMySQLScyllaCutoverFamilyFence(ctx, candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
			nativeReportSHA256, familySHA256, intent.PlanSHA256, intent.ArchiveSHA256, intent.ProjectionSHA256, intent.FenceSHA256,
			archive, original, returned, use)
		return err
	}
}

func cutoverMySQLFamilyRows(projection MySQLScyllaCutoverFamilyProjection) ([]executionstorage.MySQLReverseStageRow, error) {
	rows := make([]executionstorage.MySQLReverseStageRow, 0, len(projection.Rows)+len(projection.RunnerRows)+len(projection.Attempts))
	rows = append(rows, projection.Rows...)
	rows = append(rows, projection.RunnerRows...)
	for _, attempt := range projection.Attempts {
		row, err := executionstorage.NewScyllaMySQLFamilyLineageRow(map[string]any{
			"root_run_id": attempt.RootRunID, "child_run_id": attempt.ChildRunID, "parent_run_id": attempt.ParentRunID, "node_id": attempt.NodeID,
			"project_id": attempt.ProjectID, "workflow_id": attempt.WorkflowID, "attempt": int64(attempt.Attempt), "operation_id": attempt.Operation.String(),
			"workflow_generation": attempt.WorkflowGeneration, "workflow_fingerprint": attempt.WorkflowFingerprint,
			"sealed": attempt.Sealed, "current_attachment": attempt.CurrentAttachment,
		})
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}
