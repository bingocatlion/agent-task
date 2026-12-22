// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"agentflow/internal/domain"
)

const (
	MySQLMongoInsightHistoryVersion = 1
	mysqlMongoInsightHistoryScope   = "project-executions-with-source-user-attribution"
	mysqlMongoInsightHistoryHeader  = "insight_history_coverage"
	mysqlMongoInsightHistoryRow     = "insight_history_execution"
	mysqlMongoMaxInsightHistoryRows = 10_000
	mysqlMongoMaxInsightPayload     = 128 << 10
)

// mysqlMongoInsightHistoryExecution preserves immutable usage evidence and
// only the source attribution used by that execution. Execution URLs may
// contain secrets in query parameters or paths; archive no URL bytes.
type mysqlMongoInsightHistoryExecution struct {
	ID            string
	ExecutionKey  string
	SourceID      string
	ProjectID     string
	UserID        int64
	ContentSHA256 string
	FinishedAt    time.Time
	ReceivedAt    time.Time
	URLOmitted    bool
	Execution     domain.InsightExecution
}

func insightHistoryDigest(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

func insightHistoryKey(sourceID, executionID string) string {
	return insightHistoryDigest([]byte(sourceID + "\x00" + executionID))
}

func validInsightHistoryID(id string) bool {
	return strings.TrimSpace(id) != "" && len(id) <= 256 && !strings.ContainsRune(id, 0)
}

func (r mysqlMongoInsightHistoryExecution) valid(projectID string) bool {
	e := r.Execution
	return r.ProjectID == projectID && validInsightHistoryID(projectID) &&
		validInsightHistoryID(r.SourceID) && validInsightHistoryID(e.ID) && validInsightHistoryID(e.ExternalExecutionID) &&
		r.ID == insightHistoryKey(r.SourceID, e.ID) && r.ExecutionKey == insightHistoryKey(r.SourceID, e.ExternalExecutionID) &&
		migrationDigestPattern.MatchString(r.ContentSHA256) && e.Type == "workflow_execution" &&
		validInsightHistoryID(e.Workflow.ID) && validInsightHistoryID(e.Workflow.Name) &&
		(e.Status == "succeeded" || e.Status == "failed" || e.Status == "cancelled") &&
		!e.StartedAt.IsZero() && !e.FinishedAt.Before(e.StartedAt) && r.FinishedAt.Equal(e.FinishedAt) && !r.ReceivedAt.IsZero() &&
		len(e.Usage) > 0 && len(e.Usage) <= 64 && len(e.ExternalUserID) <= 128 && e.URL == "" &&
		(e.ExternalUserID == "" && r.UserID == 0 || e.ExternalUserID != "" && r.UserID > 0)
}

func insightHistorySourceRow(row mysqlMongoInsightHistoryExecution, payload []byte, projectID, sourceID, sourceProjectID, payloadSourceID, payloadProjectID, mappedUser string) (mysqlMongoInsightHistoryExecution, error) {
	var zero mysqlMongoInsightHistoryExecution
	if sourceID != row.SourceID || sourceID != payloadSourceID || sourceProjectID != projectID ||
		payloadProjectID != projectID || len(payload) == 0 || len(payload) > mysqlMongoMaxInsightPayload {
		return zero, errors.New("MySQL Insight history lacks an exact project source")
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&row.Execution); err != nil || decoder.Decode(new(any)) != io.EOF {
		return zero, errors.New("MySQL Insight history has an invalid immutable execution payload")
	}
	// MySQL normalizes JSON key order and spacing. The repository hashes
	// encoding/json's typed encoding before sending the payload to MySQL.
	canonical, err := json.Marshal(row.Execution)
	if err != nil || insightHistoryDigest(canonical) != row.ContentSHA256 {
		return zero, errors.New("MySQL Insight historical execution differs from its original content digest")
	}
	if row.Execution.ExternalUserID != "" {
		var userID int64
		if json.Unmarshal([]byte(mappedUser), &userID) != nil || userID <= 0 || userID != row.UserID {
			return zero, errors.New("MySQL Insight history has a conflicting original user mapping")
		}
	}
	row.FinishedAt, row.ReceivedAt = row.FinishedAt.UTC(), row.ReceivedAt.UTC()
	row.URLOmitted = row.Execution.URL != ""
	row.Execution.URL = ""
	if !row.valid(projectID) {
		return zero, errors.New("MySQL Insight history has a mismatched execution identity or clock")
	}
	return row, nil
}

func (b *mysqlMongoProjectExportBuilder) collectInsightHistory(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	// Index the project in SQL and validate every joined identity in Go.
	// Extract just the one source user-map entry selected by this execution.
	// The credential columns and the full source JSON never leave MySQL.
	const query = `SELECT e.id,e.execution_key,e.source_id,e.project_id,e.user_id,e.content_hash,e.finished_at,e.received_at,
		CASE WHEN OCTET_LENGTH(CAST(e.payload AS CHAR CHARACTER SET utf8mb4)) <= ? THEN e.payload ELSE NULL END,
		s.id,s.project_id,JSON_UNQUOTE(JSON_EXTRACT(s.payload,'$.id')),
		JSON_UNQUOTE(JSON_EXTRACT(s.payload,'$.projectId')),
		COALESCE(JSON_EXTRACT(s.payload, CONCAT('$.userMappings.', JSON_QUOTE(JSON_UNQUOTE(JSON_EXTRACT(e.payload,'$.externalUserId'))))), '')
		FROM insight_executions AS e LEFT JOIN insight_sources AS s ON s.id=e.source_id
		WHERE e.project_id=? ORDER BY CAST(e.id AS BINARY) LIMIT ?`
	rows, err := project.tx.QueryContext(ctx, query, mysqlMongoMaxInsightPayload, project.project.ID, mysqlMongoMaxInsightHistoryRows+1)
	if err != nil {
		return errors.New("could not read scoped MySQL Insight history")
	}
	defer rows.Close()
	b.rootID = ""
	var last string
	keys := make(map[string]struct{})
	count := 0
	for rows.Next() {
		var row mysqlMongoInsightHistoryExecution
		var payload []byte
		var sourceID, sourceProjectID, payloadSourceID, payloadProjectID, userMapping string
		err := rows.Scan(&row.ID, &row.ExecutionKey, &row.SourceID, &row.ProjectID, &row.UserID, &row.ContentSHA256,
			&row.FinishedAt, &row.ReceivedAt, &payload, &sourceID, &sourceProjectID, &payloadSourceID, &payloadProjectID, &userMapping)
		if err != nil || count == mysqlMongoMaxInsightHistoryRows || row.ID <= last {
			return errors.New("MySQL Insight history contains an incomplete, duplicate or out-of-bound execution row")
		}
		record, err := insightHistorySourceRow(row, payload, project.project.ID, sourceID, sourceProjectID, payloadSourceID, payloadProjectID, userMapping)
		if err != nil {
			return err
		}
		if _, exists := keys[record.ExecutionKey]; exists {
			return errors.New("MySQL Insight history contains a duplicate original execution key")
		}
		keys[record.ExecutionKey] = struct{}{}
		if err := b.row(mysqlMongoInsightHistoryRow, record.ID, record); err != nil {
			return err
		}
		last = row.ID
		count++
	}
	if rows.Err() != nil || rows.Close() != nil {
		return errors.New("could not complete the scoped MySQL Insight history scan")
	}
	// The SELECT holds metadata locks on both tables through commit.
	var tables int
	if err := project.tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES
	WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN ('insight_executions','insight_sources')
	AND TABLE_TYPE='BASE TABLE' AND ENGINE='InnoDB'`).Scan(&tables); err != nil || tables != 2 {
		return errors.New("MySQL Insight history requires two InnoDB source tables")
	}
	if err := b.row(mysqlMongoInsightHistoryHeader, project.project.ID, MySQLMongoInsightHistoryVersion, mysqlMongoInsightHistoryScope, count); err != nil {
		return err
	}
	b.snapshot.Plan.InsightHistoryVersion = MySQLMongoInsightHistoryVersion
	b.snapshot.Plan.Counts.InsightHistoryRows = count
	return nil
}

// VerifyMySQLMongoInsightHistoryProof validates only the Insight suffix
// of the independently verified journal and returns the legacy/MR prefix.
func VerifyMySQLMongoInsightHistoryProof(projectID string, version, expected int, rows []MySQLMongoProofRow) ([]MySQLMongoProofRow, error) {
	return verifyMySQLMongoInsightHistoryProof(projectID, version, expected, rows, nil)
}

func verifyMySQLMongoInsightHistoryProof(projectID string, version, expected int, rows []MySQLMongoProofRow, collect func(mysqlMongoInsightHistoryExecution)) ([]MySQLMongoProofRow, error) {
	if version == 0 && expected == 0 {
		if containsInsightHistoryProof(rows) {
			return nil, errors.New("unexpected Insight history in an unversioned MongoDB migration receipt")
		}
		return rows, nil
	}
	if version != MySQLMongoInsightHistoryVersion || expected < 0 || expected > mysqlMongoMaxInsightHistoryRows || len(rows) <= expected {
		return nil, errors.New("invalid MongoDB migration Insight history coverage")
	}
	first := len(rows) - expected - 1
	if containsInsightHistoryProof(rows[:first]) {
		return nil, errors.New("MongoDB migration journal has Insight history outside its declared archive")
	}
	var last string
	keys := make(map[string]struct{}, expected)
	for _, row := range rows[first : len(rows)-1] {
		var payload [1]mysqlMongoInsightHistoryExecution
		if err := json.Unmarshal(row.Encoded, &payload); err != nil {
			return nil, errors.New("MongoDB migration journal has invalid Insight history payload")
		}
		record := payload[0]
		if row.Kind != mysqlMongoInsightHistoryRow || !record.valid(projectID) || record.ID != row.ID || record.ID <= last {
			return nil, errors.New("MongoDB migration journal has a conflicting Insight execution identity or scope")
		}
		if _, exists := keys[record.ExecutionKey]; exists {
			return nil, errors.New("MongoDB migration journal has a duplicate original Insight execution key")
		}
		keys[record.ExecutionKey] = struct{}{}
		exact, err := json.Marshal(payload)
		if err != nil || !bytes.Equal(row.Encoded, exact) {
			return nil, errors.New("MongoDB migration journal has unexpected Insight history cells")
		}
		// When no URL was omitted, independently recheck the original
		// repository payload digest as well as the archive's source proof.
		if !record.URLOmitted {
			value, err := json.Marshal(record.Execution)
			if err != nil || insightHistoryDigest(value) != record.ContentSHA256 {
				return nil, errors.New("MongoDB migration journal has a conflicting original Insight content digest")
			}
		}
		last = record.ID
		if collect != nil {
			collect(record)
		}
	}
	coverage := rows[len(rows)-1]
	exact, err := json.Marshal([]any{version, mysqlMongoInsightHistoryScope, expected})
	if err != nil || coverage.Kind != mysqlMongoInsightHistoryHeader || coverage.ID != projectID || !bytes.Equal(coverage.Encoded, exact) {
		return nil, errors.New("MongoDB migration journal lacks exact original Insight history coverage")
	}
	return rows[:first], nil
}

func containsInsightHistoryProof(rows []MySQLMongoProofRow) bool {
	for _, row := range rows {
		if row.Kind == mysqlMongoInsightHistoryHeader || row.Kind == mysqlMongoInsightHistoryRow {
			return true
		}
	}
	return false
}
