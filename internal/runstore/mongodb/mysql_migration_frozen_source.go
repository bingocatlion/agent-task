// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// MySQLMongoFrozenSourceVerification is a read-only snapshot comparison.
type MySQLMongoFrozenSourceVerification struct {
	Kind                  string                   `json:"kind"`
	Version               int                      `json:"version"`
	Stage                 MySQLMongoProjectReceipt `json:"stage"`
	TargetWriteAuthorized bool                     `json:"targetWriteAuthorized"`
}

// VerifyMySQLMongoFrozenSource compares the original locked MySQL snapshot
// to an independently verified, fenced offline MongoDB stage.
func VerifyMySQLMongoFrozenSource(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoFrozenSourceVerification, error) {
	var zero MySQLMongoFrozenSourceVerification
	if err := intent.Validate(candidate); err != nil {
		return zero, err
	}
	target, err := openMySQLMongoCandidate(ctx, db, candidate, false)
	if err != nil {
		return zero, err
	}
	stage, err := readMySQLMongoFrozenSourceReplayStage(ctx, target, intent)
	if err != nil {
		return zero, err
	}
	if openSource == nil {
		return zero, errors.New("MongoDB frozen source verification requires an explicit MySQL source reader")
	}
	source, err := openSource(ctx)
	if err != nil {
		return zero, err
	}
	if source == nil {
		return zero, errors.New("MongoDB frozen source verification did not open a MySQL source reader")
	}
	defer source.Close()

	// The typed stage reader already checks the supported versions, row
	// counts and coverage records. Presence follows the version, even when
	// the corresponding ledger was audited and found to be empty.
	history := executionstorage.MySQLMongoOfflineHistory{
		MR:          stage.MRHistoryVersion == executionstorage.MySQLMongoMRHistoryVersion,
		MRLineage:   stage.MRHistoryVersion == executionstorage.MySQLMongoMRLineageVersion,
		Insight:     stage.InsightHistoryVersion != 0,
		IssueRoster: stage.IssueRosterVersion != 0,
	}
	err = executionstorage.WithFrozenMySQLMongoProjectExportWithHistory(ctx, source, intent.ProjectID,
		intent.SourceIdentitySHA256, intent.SourceSHA256, history,
		func(snapshot executionstorage.MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			plan := snapshot.Plan
			if plan.Version != stage.Version || plan.MRHistoryVersion != stage.MRHistoryVersion ||
				plan.InsightHistoryVersion != stage.InsightHistoryVersion || plan.IssueRosterVersion != stage.IssueRosterVersion ||
				plan.Counts.MRHistoryRows != stage.MRHistoryRowCount || plan.Counts.InsightHistoryRows != stage.InsightHistoryRowCount ||
				plan.Counts.IssueRosterRows != stage.IssueRosterRowCount {
				return errors.New("MySQL frozen source coverage differs from the verified MongoDB stage")
			}
			current, err := readMySQLMongoFrozenSourceReplayStage(ctx, target, intent)
			if err != nil {
				return err
			}
			if current != stage {
				return errors.New("MongoDB stage changed during frozen source verification")
			}
			return checkFence(ctx)
		})
	if err != nil {
		return zero, err
	}
	return MySQLMongoFrozenSourceVerification{
		Kind: "mysql-mongodb-frozen-source-verification", Version: 1, Stage: stage,
	}, nil
}

func readMySQLMongoFrozenSourceReplayStage(ctx context.Context, target mongoMigrationTarget,
	intent MySQLMongoProjectMigration,
) (MySQLMongoProjectReceipt, error) {
	return transaction(ctx, target.execution.Client(), func(ctx context.Context) (MySQLMongoProjectReceipt, error) {
		if err := checkMySQLMongoRuntimeStopped(ctx, target.execution); err != nil {
			return MySQLMongoProjectReceipt{}, err
		}
		if err := checkMySQLMongoRuntimeFence(ctx, target.execution, intent.TargetIdentitySHA256, target.journal.Database().Name()); err != nil {
			return MySQLMongoProjectReceipt{}, err
		}
		stage, err := readMySQLMongoProjectReceipt(ctx, target, intent)
		if err == nil && stage.Kind == "" {
			return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration receipt was not committed")
		}
		return stage, err
	})
}
