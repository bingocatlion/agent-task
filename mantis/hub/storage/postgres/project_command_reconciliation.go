// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func recoverProjectOwnerCommand[T any](ctx context.Context, s *Schema, key storage.ProjectKey, credential, id string, result T, err error,
	readback func(pgx.Tx) (T, error),
) (T, error) {
	return recoverTaskCommandReceipt(ctx, s.pool, id, result, err, func(tx pgx.Tx) (T, error) {
		var zero T
		_, expires, err := lockReviewAuthority(ctx, tx, key, credential, true)
		if err != nil {
			return zero, err
		}
		if err := checkTaskReceiptCredential(ctx, tx, expires); err != nil {
			return zero, err
		}
		return readback(tx)
	})
}

func checkTaskReceiptCredential(ctx context.Context, tx pgx.Tx, expires time.Time) error {
	var active bool
	if err := tx.QueryRow(ctx, `SELECT $1::timestamptz > clock_timestamp()`, expires).Scan(&active); err != nil {
		return err
	}
	if !active {
		return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return nil
}

// requireTaskCommandReceipt distinguishes an absent receipt from a successful zero result.
func requireTaskCommandReceipt[T any](result T, found bool, err error) (T, error) {
	if err == nil && !found {
		return result, errUnknownTaskCommit
	}
	return result, err
}

func findJSONCommandReceipt[T any](ctx context.Context, receipts commandReceipts, key storage.CommandKey, fingerprint string) (T, bool, error) {
	var out T
	prior, found, err := receipts.Find(ctx, key)
	if err != nil || !found {
		return out, found, err
	}
	if prior.Fingerprint != fingerprint {
		return out, true, claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	err = json.Unmarshal(prior.Body, &out)
	return out, true, err
}
