// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

type MySQLMongoFrozenInsightIdentityExport struct {
	Kind    string `json:"kind"`
	Version int    `json:"version"`
	MySQLMongoProjectMigration
	ApprovedCoverageSHA256 string                                           `json:"approvedCoverageSha256"`
	Coverage               executionstorage.MySQLMongoFrozenInsightCoverage `json:"coverage"`
	Sources                []executionstorage.MySQLMongoFrozenInsightSource `json:"sources"`
	Executions             []MySQLMongoFrozenInsightExecutionIdentity       `json:"executions"`
	TargetWriteAuthorized  bool                                             `json:"targetWriteAuthorized"`
}

type MySQLMongoFrozenInsightExecutionIdentity = executionstorage.FrozenInsightExecutionIdentity

// ExportMySQLMongoFrozenInsightIdentities replays independently approved
// coverage before disclosing the original source and execution identities.
// The result prepares an alias proposal and carries no native write authority.
func ExportMySQLMongoFrozenInsightIdentities(ctx context.Context, db *mongo.Database,
	candidate MySQLMongoCandidate, intent MySQLMongoProjectMigration,
	approved MySQLMongoFrozenInsightVerification, approvedSHA string, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoFrozenInsightIdentityExport, error) {
	return exportMySQLMongoFrozenInsightIdentities(ctx, db, candidate, intent, approved, approvedSHA, openSource, 1)
}

// ExportMySQLMongoFrozenInsightReplayEvidence emits v2 original identities
// with an exact comparison digest for each approved frozen observation.
// Equal observations do not establish continuity between source accounts.
func ExportMySQLMongoFrozenInsightReplayEvidence(ctx context.Context, db *mongo.Database,
	candidate MySQLMongoCandidate, intent MySQLMongoProjectMigration,
	approved MySQLMongoFrozenInsightVerification, approvedSHA string, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoFrozenInsightIdentityExport, error) {
	return exportMySQLMongoFrozenInsightIdentities(ctx, db, candidate, intent, approved, approvedSHA, openSource, 2)
}

func exportMySQLMongoFrozenInsightIdentities(ctx context.Context, db *mongo.Database,
	candidate MySQLMongoCandidate, intent MySQLMongoProjectMigration,
	approved MySQLMongoFrozenInsightVerification, approvedSHA string, openSource func(context.Context) (*sql.DB, error), version int,
) (MySQLMongoFrozenInsightIdentityExport, error) {
	var zero MySQLMongoFrozenInsightIdentityExport
	if approved.Kind != frozenInsightCoverageKind || approved.Version != 1 || approved.TargetWriteAuthorized ||
		approved.Candidate != candidate || approved.Stage.MySQLMongoProjectMigration != intent {
		return zero, errors.New("frozen Insight identity export requires independently approved coverage for the exact candidate and source batch")
	}
	body, err := json.Marshal(approved)
	if err != nil {
		return zero, errors.New("could not encode the approved frozen Insight coverage")
	}
	digest := sha256.Sum256(append(body, '\n'))
	if approvedSHA != hex.EncodeToString(digest[:]) {
		return zero, errors.New("frozen Insight identity export coverage differs from its approved SHA-256")
	}
	r, err := openFrozenInsightReader(ctx, db, candidate, intent, openSource)
	if err != nil {
		return zero, err
	}
	r.approved = approved
	var result MySQLMongoFrozenInsightIdentityExport
	_, err = r.read(ctx, true, nil, func(stage mysqlMongoVerifiedStage, coverage executionstorage.MySQLMongoFrozenInsightCoverage,
		roster []executionstorage.MySQLMongoFrozenInsightSource,
	) error {
		executions, err := executionstorage.ProjectFrozenInsightExecutionIdentities(intent.ProjectID, roster, stage.proof.history.Insight, coverage, version == 2)
		if err != nil {
			return err
		}
		result = MySQLMongoFrozenInsightIdentityExport{
			Kind: "mysql-mongodb-frozen-insight-identities", Version: version, MySQLMongoProjectMigration: intent,
			ApprovedCoverageSHA256: approvedSHA, Coverage: coverage, Sources: roster, Executions: executions,
		}
		return nil
	})
	if err != nil {
		return zero, err
	}
	return result, nil
}
