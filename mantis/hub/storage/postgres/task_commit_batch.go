// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

func withTaskActorBatch[T any](ctx context.Context, pool *pgxpool.Pool, key storage.ProjectKey, digest string,
	run func(pgx.Tx, string, time.Time, string) (T, error),
) (T, error) {
	var authority pgx.Batch
	authority.BeginTx(pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	var agent, policy string
	var expiry time.Time
	authority.Queue(claimActorSQL, key.Tenant, digest, key.Project).QueryRow(func(row pgx.Row) error {
		var err error
		agent, expiry, policy, err = scanClaimActor(ctx, key.Project, row)
		return err
	})
	return withTaskBatchStart(ctx, pool, &authority, func(tx pgx.Tx) (T, error) {
		return run(tx, agent, expiry, policy)
	})
}

func withTaskBatchStart[T any](ctx context.Context, pool *pgxpool.Pool, batch *pgx.Batch,
	run func(pgx.Tx) (T, error),
) (T, error) {
	var zero T
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return zero, err
	}
	defer conn.Release()

	results := conn.SendBatch(ctx, batch)
	tx := results.Tx()
	defer func() {
		if tx != nil && conn.Conn().PgConn().TxStatus() != 'I' {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = tx.Rollback(cleanupCtx)
		}
	}()
	if err := results.Close(); err != nil {
		return zero, taskStatementError(err)
	}

	return run(tx)
}

// Drain the commit in the same batch as the mutations, even if decoding a
// statement result failed. A PostgreSQL statement error aborts this transaction.
func finishTaskCommitBatch(results pgx.BatchResults, statements ...error) error {
	tag, commitErr := results.Exec()
	closeErr := results.Close()
	if err := checkTaskBatchCommit(tag, commitErr, statements...); err != nil {
		return err
	}
	if closeErr != nil {
		return errUnknownTaskCommit
	}
	return nil
}

func checkTaskBatchCommit(tag pgconn.CommandTag, commitErr error, statements ...error) error {
	for _, err := range statements {
		var database *pgconn.PgError
		if errors.As(err, &database) {
			return taskStatementError(err)
		}
	}
	if commitErr != nil {
		return taskCommitError(commitErr)
	}
	if tag.String() == "ROLLBACK" {
		return pgx.ErrTxCommitRollback
	}
	if tag.String() != "COMMIT" {
		return errUnknownTaskCommit
	}
	return nil
}

// taskReceiptTransaction lets the final receipt insert share a batch with
// COMMIT. Hold the connection directly so a successful batch does not send a
// redundant rollback when releasing a pgxpool transaction.
func taskReceiptTransaction[T any](ctx context.Context, pool *pgxpool.Pool, wrapTx func(pgx.Tx) pgx.Tx,
	apply func(pgx.Tx, *pgx.Batch) (T, error),
) (T, error) {
	var zero T
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return zero, err
	}
	defer conn.Release()
	tx, err := conn.Conn().BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return zero, err
	}
	defer func() {
		if conn.Conn().PgConn().TxStatus() != 'I' {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = tx.Rollback(cleanupCtx)
		}
	}()
	if wrapTx != nil {
		tx = wrapTx(tx)
	}

	var receipt pgx.Batch
	out, err := apply(tx, &receipt)
	if err != nil {
		return zero, taskStatementError(err)
	}
	if err := commitTaskReceipt(ctx, tx, &receipt); err != nil {
		return zero, err
	}
	return out, nil
}

func commitTaskReceipt(ctx context.Context, tx pgx.Tx, receipt *pgx.Batch) error {
	if receipt.Len() == 0 {
		return taskCommitError(tx.Commit(ctx))
	}
	receipt.Queue("commit")
	results := tx.SendBatch(ctx, receipt)
	_, receiptErr := results.Exec()
	return finishTaskCommitBatch(results, receiptErr)
}
