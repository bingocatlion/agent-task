// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func recoverRunnerOwnerCommand[T any](ctx context.Context, s *Schema, key storage.ProjectKey, credential, id string, result T, err error,
	readback func(pgx.Tx) (T, error),
) (T, error) {
	return recoverTaskCommandReceipt(ctx, s.pool, id, result, err, func(tx pgx.Tx) (T, error) {
		var zero T
		_, expires, err := lockReviewAuthority(ctx, tx, key, credential, true)
		if err != nil {
			return zero, err
		}
		if err := checkRunnerReceiptCredential(ctx, tx, expires); err != nil {
			return zero, err
		}
		return readback(tx)
	})
}

func checkRunnerReceiptCredential(ctx context.Context, tx pgx.Tx, expires time.Time) error {
	var active bool
	if err := tx.QueryRow(ctx, `SELECT $1::timestamptz > clock_timestamp()`, expires).Scan(&active); err != nil {
		return err
	}
	if !active {
		return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return nil
}
