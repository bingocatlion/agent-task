// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"agentflow/internal/insightstore"
)

// FrozenInsightExecutionIdentity records original lineage without exporting observations or credentials.
type FrozenInsightExecutionIdentity struct {
	SourceID            string `json:"sourceId"`
	RecordKey           string `json:"recordKey"`
	ExecutionKey        string `json:"executionKey"`
	RecordID            string `json:"recordId"`
	ExternalExecutionID string `json:"externalExecutionId"`
	ReplayFactsSHA256   string `json:"replayFactsSha256,omitempty"`
}

// ProjectFrozenInsightExecutionIdentities projects source-bound identities from an independently verified frozen archive.
func ProjectFrozenInsightExecutionIdentities(projectID string, roster []MySQLMongoFrozenInsightSource,
	history []MySQLMongoHistoricalInsight, coverage MySQLMongoFrozenInsightCoverage, includeReplayEvidence bool,
) ([]FrozenInsightExecutionIdentity, error) {
	if roster == nil || len(roster) != coverage.SourceCount || len(history) != coverage.ExecutionCount {
		return nil, errors.New("frozen Insight identity export differs from the approved roster or execution counts")
	}
	sources := make(map[string]struct{}, len(roster))
	var previousSource string
	for _, source := range roster {
		if includeReplayEvidence && (!ValidFrozenInsightIdentity(source.ID) || strings.TrimSpace(source.ID) != source.ID || source.ID <= previousSource) {
			return nil, errors.New("frozen Insight identity export requires unique ordered original sources")
		}
		sources[source.ID] = struct{}{}
		previousSource = source.ID
	}
	identities := make([]FrozenInsightExecutionIdentity, 0, len(history))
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
		identity := FrozenInsightExecutionIdentity{
			SourceID: row.SourceID, RecordKey: row.ID, ExecutionKey: record.ExecutionKey,
			RecordID: row.Value.ID, ExternalExecutionID: row.Value.ExternalExecutionID,
		}
		if includeReplayEvidence {
			if row.ProjectID != projectID || !ValidFrozenInsightIdentity(row.Value.ID) || !ValidFrozenInsightIdentity(row.Value.ExternalExecutionID) ||
				row.ID != insightHistoryKey(row.SourceID, row.Value.ID) || record.ExecutionKey != insightHistoryKey(row.SourceID, row.Value.ExternalExecutionID) ||
				row.ID <= previousRecord {
				return nil, errors.New("frozen Insight export requires exact source-bound record and execution keys")
			}
			if _, found := executionKeys[record.ExecutionKey]; found {
				return nil, errors.New("frozen Insight export contains a duplicate original execution key")
			}
			executionKeys[record.ExecutionKey] = struct{}{}
			previousRecord = row.ID
			var err error
			identity.ReplayFactsSHA256, err = FrozenInsightReplayFactsDigest(row)
			if err != nil {
				return nil, err
			}
		}
		identities = append(identities, identity)
	}
	return identities, nil
}

// ValidFrozenInsightIdentity checks a source, workflow or execution identifier.
func ValidFrozenInsightIdentity(value string) bool {
	return strings.TrimSpace(value) != "" && len(value) <= 256 && !strings.ContainsRune(value, 0) && utf8.ValidString(value)
}

// FrozenInsightReplayFactsDigest compares typed report facts after a source
// relationship has been established independently. URLs, presentation names,
// source-local user identifiers and arrival times are transport metadata.
func FrozenInsightReplayFactsDigest(row insightstore.Execution) (string, error) {
	v := row.Value
	if !ValidFrozenInsightIdentity(row.ProjectID) || !ValidFrozenInsightIdentity(row.SourceID) ||
		!ValidFrozenInsightIdentity(v.ID) || !ValidFrozenInsightIdentity(v.ExternalExecutionID) || !ValidFrozenInsightIdentity(v.Workflow.ID) ||
		v.Type != "workflow_execution" || (v.Status != "succeeded" && v.Status != "failed" && v.Status != "cancelled") ||
		v.StartedAt.IsZero() || v.FinishedAt.Before(v.StartedAt) || len(v.Usage) == 0 || len(v.Usage) > 64 ||
		(v.ExternalUserID == "" && row.UserID != 0) || (v.ExternalUserID != "" && row.UserID <= 0) {
		return "", errors.New("frozen Insight replay evidence requires exact scoped facts and attribution")
	}
	// Use the same projection for the archived facts and a future native
	// replay. Leave usage ordering, duration presence, and exact clocks intact.
	v.URL, v.Workflow.Name, v.ExternalUserID = "", "", ""
	v.StartedAt, v.FinishedAt = v.StartedAt.UTC(), v.FinishedAt.UTC()
	body, err := json.Marshal([]any{"mantis-frozen-insight-replay-facts-v1", row.ProjectID, row.UserID, v})
	if err != nil {
		return "", errors.New("could not encode frozen Insight replay facts")
	}
	return insightHistoryDigest(body), nil
}
