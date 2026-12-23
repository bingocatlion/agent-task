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

type MySQLMongoFrozenInsightExecutionIdentity struct {
	SourceID            string `json:"sourceId"`
	RecordKey           string `json:"recordKey"`
	ExecutionKey        string `json:"executionKey"`
	RecordID            string `json:"recordId"`
	ExternalExecutionID string `json:"externalExecutionId"`
}

// ExportMySQLMongoFrozenInsightIdentities replays independently approved
// coverage before disclosing the original source and execution identities.
// The result prepares an alias proposal and carries no native write authority.
func ExportMySQLMongoFrozenInsightIdentities(ctx context.Context, db *mongo.Database,
	candidate MySQLMongoCandidate, intent MySQLMongoProjectMigration,
	approved MySQLMongoFrozenInsightVerification, approvedSHA string, openSource func(context.Context) (*sql.DB, error),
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
		executions, err := frozenInsightExecutionIdentities(roster, stage.proof.history.Insight, coverage)
		if err != nil {
			return err
		}
		result = MySQLMongoFrozenInsightIdentityExport{
			Kind: "mysql-mongodb-frozen-insight-identities", Version: 1, MySQLMongoProjectMigration: intent,
			ApprovedCoverageSHA256: approvedSHA, Coverage: coverage, Sources: roster, Executions: executions,
		}
		return nil
	})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func frozenInsightExecutionIdentities(roster []executionstorage.MySQLMongoFrozenInsightSource,
	history []executionstorage.MySQLMongoHistoricalInsight, coverage executionstorage.MySQLMongoFrozenInsightCoverage,
) ([]MySQLMongoFrozenInsightExecutionIdentity, error) {
	if roster == nil || len(roster) != coverage.SourceCount || len(history) != coverage.ExecutionCount {
		return nil, errors.New("frozen Insight identity export differs from the approved roster or execution counts")
	}
	sources := make(map[string]struct{}, len(roster))
	for _, source := range roster {
		sources[source.ID] = struct{}{}
	}
	identities := make([]MySQLMongoFrozenInsightExecutionIdentity, 0, len(history))
	for _, record := range history {
		row := record.Observation
		if _, ok := sources[row.SourceID]; !ok {
			return nil, errors.New("frozen Insight execution refers to a source outside the verified roster")
		}
		identities = append(identities, MySQLMongoFrozenInsightExecutionIdentity{
			SourceID: row.SourceID, RecordKey: row.ID, ExecutionKey: record.ExecutionKey,
			RecordID: row.Value.ID, ExternalExecutionID: row.Value.ExternalExecutionID,
		})
	}
	return identities, nil
}
