// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"agentflow/internal/domain"
)

type MySQLMigrationRootLog struct {
	RunID    string `json:"-"`
	Sequence int64  `json:"-"`
	Payload  []byte `json:"-"`
}

// WalkLogs visits original, previously verified log rows in ascending source
// sequence while the settled root callback owns its consistent snapshot. The
// caller may retain or insert a row without reentering the source transaction.
func (root *MySQLSettledMigrationRoot) WalkLogs(ctx context.Context, visit func(MySQLMigrationRootLog) error) error {
	if root.tx == nil || visit == nil {
		return errors.New("an active MySQL source callback and log visitor are required")
	}
	_, err := walkMySQLMigrationRootLogs(ctx, root.tx, root.sourceRunID, root.sourceProjectID, root.sourceLogSequence, visit)
	return err
}

func walkMySQLMigrationRootLogs(ctx context.Context, tx *sql.Tx, runID, projectID string, cursor sql.NullInt64, visit func(MySQLMigrationRootLog) error) (int, error) {
	if cursor.Valid && cursor.Int64 < 0 {
		return 0, errors.New("MySQL settled root has a negative original log cursor")
	}
	rows, err := tx.QueryContext(ctx, `SELECT run_id, seq, payload FROM run_logs WHERE run_id = ? ORDER BY seq`, runID)
	if err != nil {
		return 0, fmt.Errorf("read MySQL settled root logs: %w", err)
	}
	defer rows.Close()
	var previous int64
	var count int
	for rows.Next() {
		var log MySQLMigrationRootLog
		if err := rows.Scan(&log.RunID, &log.Sequence, &log.Payload); err != nil {
			return 0, fmt.Errorf("read MySQL settled root log row: %w", err)
		}
		// The header can be ahead of the last retained log and the rows can
		// have gaps. Neither permits a row beyond the original high-water mark.
		if !cursor.Valid || log.Sequence <= previous || log.Sequence > cursor.Int64 {
			return 0, errors.New("MySQL settled root log row lies outside the original log cursor")
		}
		if err := checkMySQLMigrationJSON("run_logs.payload", log.Payload, '{', true); err != nil {
			return 0, err
		}
		var payload domain.LogRecord
		if json.Unmarshal(log.Payload, &payload) != nil || log.Sequence != payload.Sequence {
			return 0, errors.New("MySQL settled root log row and payload cursors disagree")
		}
		// Physical scope is authoritative for legacy payloads that omitted
		// embedded scope. An explicit conflicting identity is never imported.
		if log.RunID != runID || (payload.Context.RunID != "" && payload.Context.RunID != runID) ||
			(payload.Context.ProjectID != "" && payload.Context.ProjectID != projectID) {
			return 0, errors.New("MySQL settled root log has conflicting or out-of-scope identity")
		}
		if visit != nil {
			if err := visit(log); err != nil {
				return 0, err
			}
		}
		previous = log.Sequence
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("read MySQL settled root logs: %w", err)
	}
	return count, nil
}
