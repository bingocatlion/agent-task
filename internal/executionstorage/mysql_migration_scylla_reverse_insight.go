// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/domain"
)

var scyllaMySQLReverseInsightManifest = []reverseManifestRelation{
	{name: "insight_sources", columns: "id:s project_id:s token_hash:s payload:j expires_at:d revoked_at:d", order: "id"},
	{name: "insight_executions", columns: "id:s execution_key:s source_id:s project_id:s user_id:i payload:j content_hash:s finished_at:d received_at:d", order: "id"},
}

// ProjectScyllaMySQLReverseInsightRows reconstructs ordinary MySQL read rows
// from the already approved, credential-free source roster and frozen archive.
// Archived source credentials and execution URLs never enter the candidate.
func ProjectScyllaMySQLReverseInsightRows(snapshot MySQLMongoProjectSnapshot, approved MySQLMongoFrozenInsightCoverage,
	roster []MySQLMongoFrozenInsightSource,
) ([]MySQLReverseStageRow, error) {
	plan := snapshot.Plan
	if err := VerifyMySQLMongoFrozenInsightSourceRoster(plan.ProjectID, plan.SourceSHA256, approved, roster); err != nil {
		return nil, err
	}
	if plan.InsightHistoryVersion != MySQLMongoInsightHistoryVersion || plan.Counts.InsightHistoryRows != approved.ExecutionCount {
		return nil, errors.New("ScyllaDB report return requires complete approved Insight execution coverage")
	}
	if digest, err := HashMySQLMongoProjectRowsForVersion(plan.Version, snapshot.ProofRows); err != nil || digest != plan.SourceSHA256 {
		return nil, errors.New("ScyllaDB report return Insight archive differs from the frozen MySQL source proof")
	}
	proof, _, _, err := readMySQLMongoIssueRoster(plan.ProjectID, plan.IssueRosterVersion, plan.Counts.IssueRosterRows, snapshot.ProofRows)
	if err != nil {
		return nil, err
	}
	relations := mysqlReverseRelationsFor(scyllaMySQLReverseInsightManifest)
	sources := make(map[string]domain.InsightSource, len(roster))
	for _, source := range roster {
		row := domain.InsightSource{ID: source.ID, ProjectID: plan.ProjectID, Name: source.ID, RevokedAt: source.RevokedAt,
			UserMappings: make(map[string]int64)}
		if source.ExpiresAt != nil {
			row.ExpiresAt = *source.ExpiresAt
		}
		sources[source.ID] = row
	}
	observations := make([]mysqlMongoInsightHistoryExecution, 0, approved.ExecutionCount)
	if _, err := verifyMySQLMongoInsightHistoryProof(plan.ProjectID, plan.InsightHistoryVersion, approved.ExecutionCount, proof,
		func(row mysqlMongoInsightHistoryExecution) { observations = append(observations, row) }); err != nil {
		return nil, err
	}
	rows := make([]MySQLReverseStageRow, 0, len(roster)+len(observations))
	for _, row := range observations {
		source, exists := sources[row.SourceID]
		if !exists {
			return nil, errors.New("ScyllaDB report return observation lacks an approved Insight source")
		}
		if external := row.Execution.ExternalUserID; external != "" {
			if previous := source.UserMappings[external]; previous != 0 && previous != row.UserID {
				return nil, errors.New("ScyllaDB report return has conflicting Insight user attribution")
			}
			source.UserMappings[external] = row.UserID
		}
		payload, err := json.Marshal(row.Execution)
		if err != nil {
			return nil, err
		}
		projected, err := newMySQLReverseStageRow(relations, "insight_executions", map[string]any{
			"id": row.ID, "execution_key": row.ExecutionKey, "source_id": row.SourceID, "project_id": row.ProjectID, "user_id": row.UserID,
			"payload": json.RawMessage(payload), "content_hash": insightHistoryDigest(payload), "finished_at": row.FinishedAt, "received_at": row.ReceivedAt,
		})
		if err != nil {
			return nil, err
		}
		rows = append(rows, projected)
	}
	for _, source := range roster {
		payload, err := json.Marshal(sources[source.ID])
		if err != nil {
			return nil, err
		}
		projected, err := newMySQLReverseStageRow(relations, "insight_sources", map[string]any{
			"id": source.ID, "project_id": plan.ProjectID, "token_hash": nil, "payload": json.RawMessage(payload),
			"expires_at": mysqlReverseInsightClock(source.ExpiresAt), "revoked_at": mysqlReverseInsightClock(source.RevokedAt),
		})
		if err != nil {
			return nil, err
		}
		rows = append(rows, projected)
	}
	return rows, nil
}

func mysqlReverseInsightClock(instant *time.Time) any {
	if instant == nil {
		return nil
	}
	return instant.UTC()
}
