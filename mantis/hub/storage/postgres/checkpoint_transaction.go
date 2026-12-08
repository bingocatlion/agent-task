// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

func (p *taskStore) saveCheckpointTransaction(ctx context.Context, in storage.ActiveTaskLease, payload []byte) (*storage.TaskLease, error) {
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	var authority pgx.Batch
	authority.BeginTx(pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	var agent string
	var expiry time.Time
	authority.Queue(claimActorSQL, in.Tenant, credentialDigest(in.Credential), in.Project).QueryRow(func(row pgx.Row) error {
		var err error
		agent, expiry, _, err = scanClaimActor(ctx, in.Project, row)
		return err
	})
	results := conn.SendBatch(ctx, &authority)
	tx := results.Tx()
	defer func() {
		if tx != nil && conn.Conn().PgConn().TxStatus() != 'I' {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = tx.Rollback(cleanupCtx)
		}
	}()
	if err := results.Close(); err != nil {
		return nil, taskStatementError(err)
	}

	return commitCheckpointBatch(ctx, tx, in, agent, expiry, payload)
}

func commitCheckpointBatch(ctx context.Context, tx pgx.Tx, in storage.ActiveTaskLease, agent string, expiry time.Time, payload []byte) (*storage.TaskLease, error) {
	// Authorization has been checked. The lock, a fresh mutation statement and
	// COMMIT are sent together. All effects are derived from the renewed row,
	// so a missing project, expired credential or stale lease writes nothing.
	var batch pgx.Batch
	batch.Queue(projectRowWriteLockSQL, in.Tenant, in.Project)
	batch.Queue(saveActiveCheckpointSQL, in.Tenant, in.Project, in.TaskID, agent, credentialDigest(in.ClaimToken),
		in.LeaseGeneration, expiry, storage.DefaultTaskLease.Milliseconds(), payload)
	batch.Queue("commit")

	results := tx.SendBatch(ctx, &batch)
	// Read each statement result even for logical rejection so the already
	// dispatched commit is drained before the connection can be reused.
	var project string
	lockErr := results.QueryRow().Scan(&project)
	var credentialActive bool
	lease, writeErr := scanIssuedLease(results.QueryRow(), in.TaskID, in.ClaimToken, &credentialActive)
	tag, commitErr := results.Exec()
	closeErr := results.Close()

	for _, err := range []error{lockErr, writeErr} {
		var database *pgconn.PgError
		if errors.As(err, &database) {
			return nil, taskStatementError(err)
		}
	}
	if commitErr != nil {
		return nil, taskCommitError(commitErr)
	}
	if tag.String() == "ROLLBACK" {
		return nil, pgx.ErrTxCommitRollback
	}
	if tag.String() != "COMMIT" || closeErr != nil {
		return nil, errUnknownTaskCommit
	}
	if errors.Is(lockErr, pgx.ErrNoRows) {
		return nil, claimFault("NOT_FOUND", "Project not found.")
	}
	if lockErr != nil || writeErr != nil {
		return nil, errUnknownTaskCommit
	}
	if !credentialActive {
		return nil, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return lease, checkActiveLease(lease.AgentID != "")
}
