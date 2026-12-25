// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"

	"agentflow/internal/executionstorage"
)

func validateMySQLMongoHandoffInsightApproval(intent MySQLMongoHandoffIntent, approved *MySQLMongoFrozenInsightVerification) error {
	if approved == nil && intent.FrozenInsightSHA256 == "" {
		return nil
	}
	if approved == nil || !mongoMigrationSHA(intent.FrozenInsightSHA256) ||
		approved.Kind != frozenInsightCoverageKind || approved.Version != 1 ||
		approved.TargetWriteAuthorized || approved.Stage.TargetWriteAuthorized ||
		approved.Candidate != intent.Candidate || approved.Stage.MySQLMongoProjectMigration != intent.Stage ||
		approved.Stage.InsightHistoryVersion != executionstorage.MySQLMongoInsightHistoryVersion ||
		!mongoMigrationSHA(approved.Coverage.SourceRosterSHA) || approved.Coverage.SourceCount < 0 ||
		approved.Coverage.ExecutionCount < 0 || approved.Coverage.ExecutionCount != approved.Stage.InsightHistoryRowCount {
		return errors.New("MongoDB handoff requires independent frozen Insight coverage for its exact candidate, source and stage")
	}
	digest, err := hashMySQLMongoReport(approved.Stage)
	if err != nil || digest != intent.VerifiedStageSHA256 {
		return errors.New("MongoDB handoff Insight approval differs from the exact independently verified stage SHA-256")
	}
	digest, err = hashMySQLMongoReport(approved)
	if err != nil || digest != intent.FrozenInsightSHA256 {
		return errors.New("MongoDB handoff Insight approval differs from its exact approved coverage SHA-256")
	}
	return nil
}
