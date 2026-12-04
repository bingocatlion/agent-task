// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type cutoverHandoff struct {
	body      []byte
	nextState string
}

type handoffAuthority struct {
	now      time.Time
	archived cutoverHandoff
	prior    *storage.Receipt
	active   bool
}

// The SQLite source deduplicates handoffs per Agent across projects, so a
// matching archive takes precedence over a project-scoped native receipt.
func lockHandoffAuthority(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, agent string, expiry time.Time) (handoffAuthority, error) {
	var out handoffAuthority
	var batch pgx.Batch
	queueProjectRowLock(&batch, in.ProjectKey)
	queueLeaseObservation(&batch, in.ActiveTaskLease, agent, expiry, func(at time.Time, active bool) error {
		out.now, out.active = at, active
		return nil
	})
	batch.Queue(`SELECT project_id,task_id,fingerprint,convert_to(body::text,'UTF8'),next_state,true AS imported
		FROM mantis.cutover_handoff_receipts WHERE tenant_id=$1 AND principal_id=$2 AND request_id=$3
		UNION ALL
		SELECT project_id,'',fingerprint,body,'',false FROM mantis.command_receipts
		WHERE tenant_id=$1 AND principal_id=$2 AND request_id=$3 AND project_id=$4 AND kind='task-handoff'
		ORDER BY imported DESC LIMIT 1`, in.Tenant, agent, in.RequestID, in.Project).QueryRow(func(row pgx.Row) error {
		var err error
		out.archived, out.prior, err = scanStoredHandoff(row, in)
		return err
	})
	err := tx.SendBatch(ctx, &batch).Close()
	return out, err
}

func scanStoredHandoff(row pgx.Row, in storage.TaskHandoff) (cutoverHandoff, *storage.Receipt, error) {
	var receipt storage.Receipt
	var project, task, nextState string
	var imported bool
	err := row.Scan(&project, &task, &receipt.Fingerprint, &receipt.Body, &nextState, &imported)
	if errors.Is(err, pgx.ErrNoRows) {
		return cutoverHandoff{}, nil, nil
	}
	if err != nil {
		return cutoverHandoff{}, nil, err
	}
	if !imported {
		return cutoverHandoff{}, &receipt, nil
	}
	if project != in.Project || task != in.TaskID || receipt.Fingerprint != in.SQLiteInputSHA256 {
		return cutoverHandoff{}, nil, claimFault("CONFLICT", "Request ID was used for a different handoff.")
	}
	return cutoverHandoff{body: receipt.Body, nextState: nextState}, nil, nil
}
