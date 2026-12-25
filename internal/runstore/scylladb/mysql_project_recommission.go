// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"agentflow/internal/executionstorage"
)

// MySQLScyllaWorkerRecommissionPlan records a read-only observation. A future
// decision must recheck the fences and the absence of the proposed role.
type MySQLScyllaWorkerRecommissionPlan struct {
	Kind                       string                           `json:"kind"`
	Version                    int                              `json:"version"`
	RestoreCatalogVersion      int                              `json:"restoreCatalogVersion"`
	ForwardVerifiedStageSHA256 string                           `json:"forwardVerifiedStageSha256"`
	RetiredWorkerRole          string                           `json:"retiredWorkerRole"`
	NextWorkerRole             string                           `json:"nextWorkerRole"`
	VerifiedRestoreSHA256      string                           `json:"verifiedRestoreSha256"`
	Restore                    MySQLScyllaProjectRestoreReceipt `json:"restore"`
	RuntimeWriterAuthorized    bool                             `json:"runtimeWriterAuthorized"`
}

// PlanMySQLScyllaWorkerRecommission verifies the sealed v27 restore without
// creating a login, granting privileges or reopening the retired Worker.
func PlanMySQLScyllaWorkerRecommission(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, restore MySQLScyllaProjectRestoreIntent,
	nextWorkerRole, verifiedRestoreSHA256 string,
) (MySQLScyllaWorkerRecommissionPlan, error) {
	var zero MySQLScyllaWorkerRecommissionPlan
	if err := validateScyllaWorkerRecommissionPlan(candidate, handoff, restore, nextWorkerRole, verifiedRestoreSHA256); err != nil {
		return zero, err
	}
	// Verification pins both MySQL fences and checks the exact auditor-only
	// role inventory. Any additional role, even a locked one, fails that check.
	receipt, err := RestoreMySQLScyllaProject(ctx, candidate, auditorPassword, "", original, returned, handoff, restore, false)
	if err != nil {
		return zero, err
	}
	return bindMySQLScyllaWorkerRecommission(handoff, receipt, nextWorkerRole, verifiedRestoreSHA256)
}

func validateScyllaWorkerRecommissionPlan(candidate MySQLScyllaCandidate, handoff MySQLScyllaHandoffIntent,
	restore MySQLScyllaProjectRestoreIntent, nextWorkerRole, verifiedRestoreSHA256 string,
) error {
	format := restore.Return.Stage.Source.Format
	if (format != executionstorage.ScyllaMySQLReverseNativeIssueFormat && format != executionstorage.ScyllaMySQLReverseInsightFormat) ||
		handoff.Stage.ReportHistory != (format == executionstorage.ScyllaMySQLReverseInsightFormat) ||
		!validMySQLHistorySHA256(verifiedRestoreSHA256) {
		return errors.New("ScyllaDB Worker recommission requires the matching native Issue or report return format and exact verified restore SHA-256")
	}
	if !mySQLStageRolePattern.MatchString(nextWorkerRole) || slices.Contains([]string{
		candidate.Administrator.Username, candidate.Stager, candidate.Reader, handoff.RuntimeRole,
		restore.Return.ScyllaAuditor, restore.Restorer,
	}, nextWorkerRole) {
		return errors.New("ScyllaDB Worker recommission requires a fresh role distinct from all prior roles")
	}
	return nil
}

func bindMySQLScyllaWorkerRecommission(handoff MySQLScyllaHandoffIntent, receipt MySQLScyllaProjectRestoreReceipt,
	nextWorkerRole, verifiedRestoreSHA256 string,
) (MySQLScyllaWorkerRecommissionPlan, error) {
	digest, err := hashMySQLScyllaReport(receipt)
	if err != nil || digest != verifiedRestoreSHA256 {
		return MySQLScyllaWorkerRecommissionPlan{}, errors.New("ScyllaDB Worker recommission restore differs from the verified restore SHA-256")
	}
	return MySQLScyllaWorkerRecommissionPlan{
		Kind: "scylladb-mysql-worker-recommission-plan", Version: 1,
		RestoreCatalogVersion:      scyllaNativeIssueProjectRestoreCatalogVersion,
		ForwardVerifiedStageSHA256: handoff.VerifiedStageSHA256, RetiredWorkerRole: handoff.RuntimeRole,
		NextWorkerRole: nextWorkerRole, VerifiedRestoreSHA256: digest, Restore: receipt,
		RuntimeWriterAuthorized: false,
	}, nil
}
