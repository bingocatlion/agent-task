// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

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
	ReplayFactsSHA256   string `json:"replayFactsSha256,omitempty"`
}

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
		executions, err := frozenInsightExecutionIdentities(intent.ProjectID, roster, stage.proof.history.Insight, coverage, version == 2)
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

func frozenInsightExecutionIdentities(projectID string, roster []executionstorage.MySQLMongoFrozenInsightSource,
	history []executionstorage.MySQLMongoHistoricalInsight, coverage executionstorage.MySQLMongoFrozenInsightCoverage, includeReplayEvidence bool,
) ([]MySQLMongoFrozenInsightExecutionIdentity, error) {
	if roster == nil || len(roster) != coverage.SourceCount || len(history) != coverage.ExecutionCount {
		return nil, errors.New("frozen Insight identity export differs from the approved roster or execution counts")
	}
	sources := make(map[string]struct{}, len(roster))
	var previousSource string
	for _, source := range roster {
		if includeReplayEvidence && (!validFrozenInsightIdentity(source.ID) || strings.TrimSpace(source.ID) != source.ID || source.ID <= previousSource) {
			return nil, errors.New("frozen Insight identity export requires unique ordered original sources")
		}
		sources[source.ID] = struct{}{}
		previousSource = source.ID
	}
	identities := make([]MySQLMongoFrozenInsightExecutionIdentity, 0, len(history))
	var executionKeys map[string]struct{}
	if includeReplayEvidence {
		executionKeys = make(map[string]struct{}, len(history))
	}
	var previousRecord string
	for _, record := range history {
		row := record.Observation
		if _, ok := sources[row.SourceID]; !ok {
			return nil, errors.New("frozen Insight execution refers to a source outside the verified roster")
		}
		identity := MySQLMongoFrozenInsightExecutionIdentity{
			SourceID: row.SourceID, RecordKey: row.ID, ExecutionKey: record.ExecutionKey,
			RecordID: row.Value.ID, ExternalExecutionID: row.Value.ExternalExecutionID,
		}
		if includeReplayEvidence {
			if row.ProjectID != projectID || !validFrozenInsightIdentity(row.Value.ID) || !validFrozenInsightIdentity(row.Value.ExternalExecutionID) ||
				row.ID != insightKey(row.SourceID, row.Value.ID) || record.ExecutionKey != insightKey(row.SourceID, row.Value.ExternalExecutionID) ||
				row.ID <= previousRecord {
				return nil, errors.New("frozen Insight export requires exact source-bound record and execution keys")
			}
			if _, found := executionKeys[record.ExecutionKey]; found {
				return nil, errors.New("frozen Insight export contains a duplicate original execution key")
			}
			executionKeys[record.ExecutionKey] = struct{}{}
			previousRecord = row.ID
			var err error
			identity.ReplayFactsSHA256, err = frozenInsightReplayFactsDigest(row)
			if err != nil {
				return nil, err
			}
		}
		identities = append(identities, identity)
	}
	return identities, nil
}

func validFrozenInsightIdentity(value string) bool {
	return strings.TrimSpace(value) != "" && len(value) <= 256 && !strings.ContainsRune(value, 0) && utf8.ValidString(value)
}
