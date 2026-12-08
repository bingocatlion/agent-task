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

func findJSONCommandReceipt[T any](ctx context.Context, receipts storage.ReceiptWriter, key storage.CommandKey, fingerprint string) (T, bool, error) {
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

// runKeyedReceiptCommand uses the normal authorization and receipt codec in
// a fresh transaction. A missing receipt cannot reach the command's mutation.
func runKeyedReceiptCommand[T any](ctx context.Context, s *Schema, writer transactionStarter, tenant, request string,
	record func(pgx.Tx, storage.ReceiptWriter) (T, error),
) (T, error) {
	var result T
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		result, err = record(tx, commandReceipts{tx, tenant})
		return err
	})
	if err != nil {
		var zero T
		result = zero
	}
	return recoverTaskCommandReceipt(ctx, s.pool, request, result, err, func(tx pgx.Tx) (T, error) {
		return record(tx, requiredCommandReceipt{commandReceipts{tx, tenant}})
	})
}

type requiredCommandReceipt struct{ receipts commandReceipts }

func (r requiredCommandReceipt) Find(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
	result, found, err := r.receipts.Find(ctx, key)
	if err == nil && !found {
		return result, false, errUnknownTaskCommit
	}
	return result, found, err
}

func (r requiredCommandReceipt) Save(context.Context, storage.CommandKey, storage.Receipt) error {
	return errUnknownTaskCommit
}

// runProjectReceiptCommand looks up committed evidence before taking the
// project writer lock. The replay callback must stop on a missing receipt.
func runProjectReceiptCommand[T any](ctx context.Context, reader, writer transactionStarter, requestID string,
	record func(pgx.Tx, bool) (T, error),
) (T, error) {
	readback := func(tx pgx.Tx) (T, error) { return record(tx, true) }
	var result T
	if requestID != "" {
		err := taskCommandWithIsolation(ctx, reader, pgx.RepeatableRead, func(tx pgx.Tx) error {
			var err error
			result, err = readback(tx)
			return err
		})
		if err == nil {
			return result, nil
		}
		if rejected := taskReceiptReadError(err); rejected != nil {
			var zero T
			return zero, rejected
		}
	}
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		result, err = record(tx, false)
		return err
	})
	if err != nil {
		var zero T
		result = zero
	}
	return recoverTaskCommandReceipt(ctx, reader, requestID, result, err, readback)
}

func projectReceiptCommandClock(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, expires time.Time, replayOnly bool) (time.Time, error) {
	var now time.Time
	var err error
	if replayOnly {
		_, now, err = scanLockedTaskProject(tx.QueryRow(ctx, `SELECT deps_unblock_on,clock_timestamp()
			FROM mantis.projects WHERE tenant_id=$1 AND id=$2`, key.Tenant, key.Project))
	} else {
		_, now, err = lockTaskProject(ctx, tx, key)
	}
	if err == nil && !expires.After(now) {
		err = claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return now, err
}
