package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func validateOptionalCommandRequestID(id string) error {
	if id != "" && !validID(id) {
		return fault("VALIDATION", "Supply a valid request ID.")
	}
	return nil
}

// commandTx classifies an uncertain commit only when the client can reconcile
// it via a durable identifier. Validation and operation errors retain their
// original code.
func commandTx[T any](ctx context.Context, db *sql.DB, requestID string, run func(*sql.Tx) (T, error)) (T, error) {
	value, err := inTx(ctx, db, run)
	var commit *transactionCommitError
	if requestID != "" && errors.As(err, &commit) {
		return value, fault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return value, err
}

// runKeyedReceiptCommand reuses the write command's receipt checks in a
// fresh authorized snapshot. Its receipt lookup must precede any mutation.
func runKeyedReceiptCommand[T any](ctx context.Context, s *Store, actor Actor, requestID string,
	record func(*sql.Tx, storage.ReceiptWriter) (T, error),
) (T, error) {
	return runSQLiteReceiptCommand(ctx, s.db, requestID, record, func(tx *sql.Tx, receipts storage.ReceiptWriter) (T, error) {
		if err := s.authorizeReadIdentity(ctx, tx, actor); err != nil {
			var zero T
			return zero, err
		}
		return record(tx, receipts)
	})
}

var errSQLiteReceiptMissing = errors.New("the original SQLite command receipt was not found")

// runSQLiteReceiptCommand checks old requests without taking the writer slot.
// On a miss, the write transaction must recheck authorization and the receipt.
func runSQLiteReceiptCommand[T any](ctx context.Context, db *sql.DB, requestID string,
	write, readback func(*sql.Tx, storage.ReceiptWriter) (T, error),
) (T, error) {
	if requestID != "" {
		found := false
		saved, err := inTxOptions(ctx, db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (T, error) {
			find := func(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
				receipt, exists, err := sqlite.Receipts(tx).Find(ctx, key)
				found = found || (exists && err == nil)
				return receipt, exists, err
			}
			return readback(tx, requiredCommandReceipt[storage.CommandKey]{find: find, unknown: errSQLiteReceiptMissing})
		})
		if found && err == nil {
			return saved, nil
		}
		if rejected := sqliteReceiptReadError(err); rejected != nil {
			var zero T
			return zero, rejected
		}
	}
	result, err := commandTx(ctx, db, requestID, func(tx *sql.Tx) (T, error) {
		return write(tx, sqlite.Receipts(tx))
	})
	return recoverSQLiteCommandReceipt(ctx, db, requestID, result, err, func(tx *sql.Tx, unknown error) (T, error) {
		return readback(tx, requiredCommandReceipt[storage.CommandKey]{find: sqlite.Receipts(tx).Find, unknown: unknown})
	})
}

// recoverSQLiteCommandReceipt opens a read-only snapshot only for uncertain keyed commits.
func recoverSQLiteCommandReceipt[T any](ctx context.Context, db *sql.DB, requestID string, result T, err error,
	readback func(*sql.Tx, error) (T, error),
) (T, error) {
	if requestID == "" || err == nil || ctx.Err() != nil || PublicFault(err).Code != "COMMIT_UNKNOWN" {
		return result, err
	}
	recovered, readErr := inTxOptions(ctx, db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (T, error) {
		return readback(tx, err)
	})
	if readErr == nil {
		return recovered, nil
	}
	if rejected := sqliteReceiptReadError(readErr); rejected != nil {
		return result, rejected
	}
	return result, err
}

func sqliteReceiptReadError(err error) error {
	var confirmed receiptResultError
	if errors.As(err, &confirmed) {
		return confirmed.error
	}
	switch PublicFault(err).Code {
	case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT", "LEASE_LOST":
		return err
	}
	return nil
}

// receiptResultError signals that the matching receipt exists but its result
// can no longer be fetched, such as after retirement of a memory revision.
type receiptResultError struct{ error }

func (e receiptResultError) Unwrap() error { return e.error }

type requiredCommandReceipt[K any] struct {
	find    func(context.Context, K) (storage.Receipt, bool, error)
	unknown error
}

func (r requiredCommandReceipt[K]) Find(ctx context.Context, key K) (storage.Receipt, bool, error) {
	value, found, err := r.find(ctx, key)
	if err == nil && !found {
		return value, false, r.unknown
	}
	return value, found, err
}

func (r requiredCommandReceipt[K]) Save(context.Context, K, storage.Receipt) error {
	return r.unknown
}

// executeTaskCommand runs commands whose replies contain no lease credentials.
// The authenticated principal is fenced before either replay or mutation.
func executeTaskCommand[T any](ctx context.Context, s *Store, actor Actor, key storage.CommandKey, payload []byte,
	run func(*sql.Tx, int64) (T, error)) (T, error) {
	return executeTaskCommandWithReplay(ctx, s, actor, key, payload, nil, run)
}

func executeTaskCommandWithReplay[T any](ctx context.Context, s *Store, actor Actor, key storage.CommandKey, payload []byte,
	replay func(*sql.Tx) (T, bool, error), run func(*sql.Tx, int64) (T, error)) (T, error) {
	var fingerprint string
	lookup := func() (taskCommandReceipt[T], error) {
		return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (taskCommandReceipt[T], error) {
			return readTaskCommandReceipt[T](ctx, sqlite.Receipts(tx), key, fingerprint)
		})
	}
	if key.RequestID != "" {
		fingerprint = hash(string(payload))
		saved, err := lookup()
		if err != nil || saved.found {
			return saved.result, err
		}
	}
	result, err := commandTx(ctx, s.db, key.RequestID, func(tx *sql.Tx) (T, error) {
		var zero T
		now := s.now().UnixMilli()
		if err := authorizeTaskWrite(ctx, tx, actor, now); err != nil {
			return zero, err
		}
		if key.RequestID == "" {
			return run(tx, now)
		}
		receipts := sqlite.Receipts(tx)
		// A peer may have committed the same key since the read-only lookup.
		saved, err := readTaskCommandReceipt[T](ctx, receipts, key, fingerprint)
		if err != nil || saved.found {
			return saved.result, err
		}
		if replay != nil {
			out, found, err := replay(tx)
			if err != nil || found {
				return out, err
			}
		}
		out, err := run(tx, now)
		if err != nil {
			return zero, err
		}
		body, err := json.Marshal(out)
		if err != nil {
			return zero, err
		}
		err = receipts.Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, Body: body})
		return out, err
	})
	if key.RequestID == "" || ctx.Err() != nil || err == nil || PublicFault(err).Code != "COMMIT_UNKNOWN" {
		return result, err
	}

	// Only a durable receipt can confirm a lost reply. Do not rerun the write
	// or use a later domain state as evidence of this command's commit.
	saved, readErr := lookup()
	if readErr == nil && saved.found {
		return saved.result, nil
	}
	if readErr != nil {
		switch PublicFault(readErr).Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return result, readErr
		}
	}
	return result, err
}

type taskCommandReceipt[T any] struct {
	result T
	found  bool
}

func readTaskCommandReceipt[T any](ctx context.Context, receipts storage.ReceiptWriter, key storage.CommandKey, fingerprint string) (taskCommandReceipt[T], error) {
	var out taskCommandReceipt[T]
	prior, found, err := receipts.Find(ctx, key)
	if err != nil || !found {
		return out, err
	}
	if prior.Fingerprint != fingerprint {
		return out, fault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	out.found = true
	err = json.Unmarshal(prior.Body, &out.result)
	return out, err
}
