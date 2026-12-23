// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

// MySQLMongoFrozenInsightCoverage attests to the physical, whole-instance
// source roster and execution count. Source IDs do not leave this read.
type MySQLMongoFrozenInsightCoverage struct {
	SourceCount     int    `json:"sourceCount"`
	ExecutionCount  int    `json:"executionCount"`
	SourceRosterSHA string `json:"sourceRosterSha256"`
}

// WithFrozenMySQLMongoInsightCoverage replays the approved typed project
// proof and keeps the original lock through both-table coverage and the
// consumer's independent destination read.
func WithFrozenMySQLMongoInsightCoverage(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	history MySQLMongoOfflineHistory,
	consume func(MySQLMongoProjectExportPlan, MySQLMongoFrozenInsightCoverage, func(context.Context) error) error,
) error {
	if !history.Insight || consume == nil {
		return errors.New("frozen Insight coverage requires a verified dated execution archive")
	}
	return withFrozenMySQLMongoProjectExportSession(ctx, source, projectID, sourceIdentity, sourceSHA, true, history,
		func(conn *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			if err := checkMySQLMongoSourceAccount(ctx, conn); err != nil {
				return err
			}
			coverage, err := readMySQLMongoFrozenInsightCoverage(ctx, conn, snapshot.Plan)
			if err != nil {
				return err
			}
			return consume(snapshot.Plan, coverage, checkFence)
		})
}

func readMySQLMongoFrozenInsightCoverage(ctx context.Context, conn *sql.Conn,
	plan MySQLMongoProjectExportPlan,
) (MySQLMongoFrozenInsightCoverage, error) {
	var zero MySQLMongoFrozenInsightCoverage
	if plan.InsightHistoryVersion != MySQLMongoInsightHistoryVersion {
		return zero, errors.New("frozen Insight coverage requires versioned original execution history")
	}
	var executionCount int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM
		(SELECT 1 FROM insight_executions LIMIT ?) AS original_executions`, plan.Counts.InsightHistoryRows+1).Scan(&executionCount); err != nil ||
		executionCount != plan.Counts.InsightHistoryRows {
		return zero, errors.New("Insight execution archive does not cover the complete original table")
	}
	// The projection excludes names, URLs, token hashes, prefixes and user
	// mappings. Used user mappings are already verified by the execution archive.
	rows, err := conn.QueryContext(ctx, `SELECT id, project_id,
		IF(JSON_TYPE(JSON_EXTRACT(payload,'$.id'))='STRING',JSON_UNQUOTE(JSON_EXTRACT(payload,'$.id')),NULL),
		IF(JSON_TYPE(JSON_EXTRACT(payload,'$.projectId'))='STRING',JSON_UNQUOTE(JSON_EXTRACT(payload,'$.projectId')),NULL),
		expires_at, revoked_at FROM insight_sources
		ORDER BY CAST(id AS BINARY) LIMIT ?`, mysqlMongoMaxInsightHistoryRows+1)
	if err != nil {
		return zero, errors.New("could not examine the complete original Insight source roster")
	}
	defer rows.Close()
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	if err := writer.Encode([]string{"mysql-mongodb-insight-source-roster-v1", plan.ProjectID, plan.SourceSHA256}); err != nil {
		return zero, err
	}
	var sourceCount int
	var previous string
	for rows.Next() {
		var id, projectID string
		var payloadID, payloadProject sql.NullString
		var expiresAt, revokedAt sql.NullTime
		if err := rows.Scan(&id, &projectID, &payloadID, &payloadProject, &expiresAt, &revokedAt); err != nil ||
			sourceCount == mysqlMongoMaxInsightHistoryRows || !validInsightHistoryID(id) || id != strings.TrimSpace(id) ||
			!utf8.ValidString(id) || id <= previous || projectID != plan.ProjectID ||
			payloadID != (sql.NullString{String: id, Valid: true}) || payloadProject != (sql.NullString{String: projectID, Valid: true}) {
			return zero, errors.New("Insight source roster contains incomplete or out-of-scope original identities")
		}
		expiresAt.Time, revokedAt.Time = expiresAt.Time.UTC(), revokedAt.Time.UTC()
		if err := writer.Encode([]any{id, projectID, expiresAt, revokedAt}); err != nil {
			return zero, err
		}
		previous = id
		sourceCount++
	}
	if rows.Err() != nil || rows.Close() != nil {
		return zero, errors.New("could not complete the original Insight source roster")
	}
	return MySQLMongoFrozenInsightCoverage{
		SourceCount: sourceCount, ExecutionCount: executionCount, SourceRosterSHA: hex.EncodeToString(digest.Sum(nil)),
	}, nil
}
