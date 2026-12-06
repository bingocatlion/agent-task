// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// recoverRunnerCommand reads committed evidence in a new snapshot. No write is
// retried after an uncertain commit.
func recoverRunnerCommand[T any](ctx context.Context, s *Schema, id string, result T, err error,
	readback func(pgx.Tx) (T, error),
) (T, error) {
	if id == "" || !errors.Is(err, errUnknownTaskCommit) {
		return result, err
	}
	var zero T
	if ctx.Err() != nil {
		return zero, keyedCommandError(id, err)
	}
	var recovered T
	readErr := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		var err error
		recovered, err = readback(tx)
		return err
	})
	if readErr == nil {
		return recovered, nil
	}
	var fault *storage.TaskClaimError
	if errors.As(readErr, &fault) {
		switch fault.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return zero, readErr
		}
	}
	return zero, keyedCommandError(id, err)
}

func recoverRunnerOwnerCommand[T any](ctx context.Context, s *Schema, key storage.ProjectKey, credential, id string, result T, err error,
	readback func(pgx.Tx) (T, error),
) (T, error) {
	return recoverRunnerCommand(ctx, s, id, result, err, func(tx pgx.Tx) (T, error) {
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
