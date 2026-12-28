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
