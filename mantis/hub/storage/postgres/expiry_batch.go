// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

// runExpiryBatch checks the original event witness after a lost commit response.
// The worker does not repeat the mutation or count changes made by another batch.
func runExpiryBatch(ctx context.Context, reader *pgxpool.Pool, writer transactionStarter, key storage.ProjectKey,
	expire func(pgx.Tx, string) (int64, error),
) (int64, error) {
	var planned int64
	batch := rand.Text()
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		planned, err = expire(tx, batch)
		return err
	})
	if err == nil {
		return planned, nil
	}
	if !errors.Is(err, errUnknownTaskCommit) {
		return 0, err
	}
	if planned > 0 && ctx.Err() == nil {
		var found bool
		readErr := reader.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.project_events
			WHERE tenant_id=$1 AND project_id=$2 AND expiry_batch=$3)`, key.Tenant, key.Project, batch).Scan(&found)
		if readErr == nil && found {
			return planned, nil
		}
	}
	return 0, claimFault("COMMIT_UNKNOWN", "The Hub could not confirm the expiry batch.")
}

// appendExpiryEvent records the witness at insertion, without updating an existing event.
func appendExpiryEvent(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, task, actor, kind, status string, now time.Time,
	batch string,
) (int64, error) {
	if batch == "" {
		return appendTaskEvent(ctx, tx, key, task, actor, kind, status, now)
	}
	const sql = `WITH ` + advanceTaskEventCursorSQL + `
		INSERT INTO mantis.project_events(tenant_id,project_id,cursor,task_id,actor,kind,status,created_at,expiry_batch)
		SELECT $1,$2,event_cursor,NULLIF($3,''),$4,$5,$6,$7,$8 FROM advanced RETURNING cursor`
	var cursor int64
	err := tx.QueryRow(ctx, sql, key.Tenant, key.Project, task, actor, kind, status, now, batch).Scan(&cursor)
	return cursor, err
}
