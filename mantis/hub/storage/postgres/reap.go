// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// Reap is used by the trusted Hub recovery worker. Agent requests go through Claim.
func (p *taskStore) Reap(ctx context.Context, key storage.ProjectKey, limit int) (int, error) {
	return p.reapOn(ctx, p.pool, key, limit)
}

func (p *taskStore) reapOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, limit int) (int, error) {
	if !validProjectKey(key) || limit < 1 || limit > maxReapBatch {
		return 0, claimFault("VALIDATION", "Recovery requires a valid project and a batch size between 1 and 64.")
	}
	released, err := runExpiryBatch(ctx, p.pool, writer, key, func(tx pgx.Tx, batch string) (int64, error) {
		_, at, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			return 0, err
		}
		count, err := reapLeases(ctx, tx, key, "", at, limit, batch)
		return int64(count), err
	})
	return int(released), err
}

func reapLeases(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, task string, now time.Time, limit int, batch string) (int, error) {
	rows, err := tx.Query(ctx, `SELECT t.id,t.attempt FROM mantis.tasks t
		WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.status='doing' AND t.lease_until<=$3
		AND ($4='' OR t.id=$4) AND `+noOccupation+`
		ORDER BY t.lease_until,t.id LIMIT $5 FOR UPDATE OF t`, key.Tenant, key.Project, now, task, limit)
	if err != nil {
		return 0, err
	}
	type expiredLease struct {
		ID      string
		Attempt int64
	}
	expired, err := pgx.CollectRows(rows, pgx.RowToStructByPos[expiredLease])
	if err != nil {
		return 0, err
	}
	for _, lease := range expired {
		status, note := "todo", "Lease expired; the task is available for recovery."
		if lease.Attempt >= storage.MaxTaskAttempts {
			status, note = "blocked", "Lease expired; retry limit reached."
		}
		_, err := tx.Exec(ctx, `UPDATE mantis.tasks SET status=$4,version=version+1,
			holder_id=NULL,claim_digest=NULL,lease_until=NULL WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
			key.Tenant, key.Project, lease.ID, status)
		if err != nil {
			return 0, err
		}
		cursor, err := appendExpiryEvent(ctx, tx, key, lease.ID, "system", "lease_expired", status, now, batch)
		batch = ""
		if err != nil {
			return 0, err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO mantis.task_notes(tenant_id,project_id,event_cursor,task_id,author,kind,body,created_at)
			VALUES($1,$2,$3,$4,'system','lease_expired',$5,$6)`, key.Tenant, key.Project, cursor, lease.ID, note, now); err != nil {
			return 0, err
		}
	}
	return len(expired), nil
}
