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
	"time"
	"unicode/utf8"
)

// MySQLMongoFrozenInsightCoverage attests to the physical, whole-instance
// source roster and execution count. The census receipt contains no source IDs.
type MySQLMongoFrozenInsightCoverage struct {
	SourceCount     int    `json:"sourceCount"`
	ExecutionCount  int    `json:"executionCount"`
	SourceRosterSHA string `json:"sourceRosterSha256"`
}

// MySQLMongoFrozenInsightSource is the credential-free projection used to
// compute the frozen source roster digest. Nil timestamps preserve SQL NULL.
type MySQLMongoFrozenInsightSource struct {
	ID        string     `json:"sourceId"`
	ExpiresAt *time.Time `json:"expiresAt"`
	RevokedAt *time.Time `json:"revokedAt"`
}

// VerifyMySQLMongoFrozenInsightSourceRoster validates an exported, credential-
// free roster against the commitment in the independently approved coverage.
func VerifyMySQLMongoFrozenInsightSourceRoster(projectID, sourceSHA string, coverage MySQLMongoFrozenInsightCoverage,
	roster []MySQLMongoFrozenInsightSource,
) error {
	if roster == nil || len(roster) != coverage.SourceCount || len(roster) > mysqlMongoMaxInsightHistoryRows {
		return errors.New("exported Insight source roster does not cover the approved original sources")
	}
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	if err := writeFrozenInsightRosterHeader(writer, projectID, sourceSHA); err != nil {
		return err
	}
	var previous string
	for _, source := range roster {
		id := source.ID
		if !validInsightHistoryID(id) || strings.TrimSpace(id) != id || !utf8.ValidString(id) || id <= previous {
			return errors.New("exported Insight roster does not have exact ordered original source identities")
		}
		var expiresAt, revokedAt sql.NullTime
		if source.ExpiresAt != nil {
			expiresAt = sql.NullTime{Time: source.ExpiresAt.UTC(), Valid: true}
		}
		if source.RevokedAt != nil {
			revokedAt = sql.NullTime{Time: source.RevokedAt.UTC(), Valid: true}
		}
		if err := writer.Encode([]any{id, projectID, expiresAt, revokedAt}); err != nil {
			return err
		}
		previous = id
	}
	if hex.EncodeToString(digest.Sum(nil)) != coverage.SourceRosterSHA {
		return errors.New("exported Insight source roster differs from the approved original source commitment")
	}
	return nil
}

func writeFrozenInsightRosterHeader(writer *json.Encoder, projectID, sourceSHA string) error {
	return writer.Encode([]string{"mysql-mongodb-insight-source-roster-v1", projectID, sourceSHA})
}

// WithFrozenMySQLMongoInsightCoverage replays the approved typed project
// proof and keeps the original lock through both-table coverage and the
// consumer's independent destination read.
func WithFrozenMySQLMongoInsightCoverage(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	history MySQLMongoOfflineHistory, includeRoster bool,
	consume func(MySQLMongoProjectExportPlan, MySQLMongoFrozenInsightCoverage, []MySQLMongoFrozenInsightSource, func(context.Context) error) error,
) error {
	if consume == nil {
		return errors.New("frozen Insight coverage requires a verified dated execution archive")
	}
	return withFrozenMySQLInsightCoverage(ctx, source, projectID, sourceIdentity, sourceSHA, history, includeRoster,
		func(snapshot MySQLMongoProjectSnapshot, coverage MySQLMongoFrozenInsightCoverage, roster []MySQLMongoFrozenInsightSource,
			checkFence func(context.Context) error,
		) error {
			return consume(snapshot.Plan, coverage, roster, checkFence)
		})
}

// WithFrozenMySQLInsightArchive verifies complete Insight coverage while
// keeping the same source snapshot available to an independent store reader.
func WithFrozenMySQLInsightArchive(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	history MySQLMongoOfflineHistory,
	consume func(MySQLMongoProjectSnapshot, MySQLMongoFrozenInsightCoverage, func(context.Context) error) error,
) error {
	if consume == nil {
		return errors.New("frozen Insight coverage requires a verified dated execution archive")
	}
	return withFrozenMySQLInsightCoverage(ctx, source, projectID, sourceIdentity, sourceSHA, history, false,
		func(snapshot MySQLMongoProjectSnapshot, coverage MySQLMongoFrozenInsightCoverage, _ []MySQLMongoFrozenInsightSource,
			checkFence func(context.Context) error,
		) error {
			return consume(snapshot, coverage, checkFence)
		})
}

func withFrozenMySQLInsightCoverage(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	history MySQLMongoOfflineHistory, includeRoster bool,
	consume func(MySQLMongoProjectSnapshot, MySQLMongoFrozenInsightCoverage, []MySQLMongoFrozenInsightSource, func(context.Context) error) error,
) error {
	if !history.Insight {
		return errors.New("frozen Insight coverage requires a verified dated execution archive")
	}
	return withFrozenMySQLMongoProjectExportSession(ctx, source, projectID, sourceIdentity, sourceSHA, true, history,
		func(conn *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			if err := checkMySQLMongoSourceAccount(ctx, conn); err != nil {
				return err
			}
			var roster []MySQLMongoFrozenInsightSource
			if includeRoster {
				roster = make([]MySQLMongoFrozenInsightSource, 0)
			}
			coverage, err := readMySQLMongoFrozenInsightCoverage(ctx, conn, snapshot.Plan, &roster)
			if err != nil {
				return err
			}
			return consume(snapshot, coverage, roster, checkFence)
		})
}

func readMySQLMongoFrozenInsightCoverage(ctx context.Context, conn *sql.Conn,
	plan MySQLMongoProjectExportPlan, roster *[]MySQLMongoFrozenInsightSource,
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
	if err := writeFrozenInsightRosterHeader(writer, plan.ProjectID, plan.SourceSHA256); err != nil {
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
		if *roster != nil {
			entry := MySQLMongoFrozenInsightSource{ID: id}
			if expiresAt.Valid {
				entry.ExpiresAt = &expiresAt.Time
			}
			if revokedAt.Valid {
				entry.RevokedAt = &revokedAt.Time
			}
			*roster = append(*roster, entry)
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
