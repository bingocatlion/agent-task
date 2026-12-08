// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type runtimeTaskWrite struct {
	storage.TaskAccess
	requestID, fingerprint, kind string
	leaseFingerprint             string
	ownerOnly                    bool
}

func (s *Schema) writeRuntimeTask(ctx context.Context, in runtimeTaskWrite, apply func(pgx.Tx, storage.RuntimeActor, time.Time) error) (storage.RuntimeTask, error) {
	return s.writeRuntimeTaskOn(ctx, s.pool, in, apply)
}

func (s *Schema) writeRuntimeTaskOn(ctx context.Context, writer transactionStarter, in runtimeTaskWrite,
	apply func(pgx.Tx, storage.RuntimeActor, time.Time) error,
) (storage.RuntimeTask, error) {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.RuntimeTask{}, err
	}
	var out storage.RuntimeTask
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, expires, err := in.authorize(ctx, tx)
		if err != nil {
			return err
		}
		key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: in.kind, RequestID: in.requestID}
		receipts := commandReceipts{tx: tx, tenant: in.Tenant}
		now, prior, err := in.lockOrReadReceipt(ctx, receipts, key, actor.Owner)
		if err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		if prior != nil {
			out, err = in.decodeReceipt(*prior)
			return err
		}
		if err := apply(tx, actor, now); err != nil {
			return err
		}
		out, err = readTaskInTx(ctx, tx, in.TaskAccess)
		if err != nil || in.requestID == "" {
			return err
		}
		body, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return receipts.Save(ctx, key, storage.Receipt{Fingerprint: in.fingerprint, Body: body})
	})
	if in.requestID == "" || !errors.Is(err, errUnknownTaskCommit) {
		return out, err
	}
	if ctx.Err() != nil {
		return storage.RuntimeTask{}, keyedCommandError(in.requestID, err)
	}
	return s.reconcileRuntimeTaskWrite(ctx, in)
}

func (in runtimeTaskWrite) authorize(ctx context.Context, tx pgx.Tx) (storage.RuntimeActor, time.Time, error) {
	actor, expires, err := lookupRuntimeActor(ctx, tx, in.Tenant, in.Credential)
	if err == nil && !actor.Owner && (in.ownerOnly || actor.Project != in.Project || actor.Scope == "read" || actor.Reviewer) {
		err = claimFault("FORBIDDEN", "Write permission is required for this task command.")
	}
	return actor, expires, err
}

// lockOrReadReceipt checks an existing receipt without waiting for project
// writers. A miss locks the project and checks again with a fresh snapshot.
func (in runtimeTaskWrite) lockOrReadReceipt(ctx context.Context, receipts commandReceipts, key storage.CommandKey, owner bool) (time.Time, *taskCommandReceipt, error) {
	tx := receipts.tx
	if in.requestID == "" {
		_, now, err := lockTaskProject(ctx, tx, in.ProjectKey)
		return now, nil, err
	}
	args := in.receiptArgs(receipts, key, owner)
	var prior taskCommandReceipt
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT prior.*,clock_timestamp() FROM (`+findTaskCommandSQL+`) prior
		WHERE EXISTS (SELECT 1 FROM mantis.projects WHERE tenant_id=$1 AND id=$2)`, args...).
		Scan(&prior.fingerprint, &prior.body, &prior.origin, &now)
	if err == nil {
		return now, &prior, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil, err
	}

	var batch pgx.Batch
	batch.Queue(lockTaskProjectSQL, in.Tenant, in.Project).QueryRow(func(row pgx.Row) error {
		_, at, err := scanLockedTaskProject(row)
		now = at
		return err
	})
	var found bool
	batch.Queue(findTaskCommandSQL, args...).QueryRow(func(row pgx.Row) error {
		var err error
		prior, found, err = scanTaskCommandReceipt(row)
		return err
	})
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return time.Time{}, nil, err
	}
	if found {
		return now, &prior, nil
	}
	return now, nil, nil
}

func (in runtimeTaskWrite) receiptArgs(receipts commandReceipts, key storage.CommandKey, owner bool) []any {
	var scyllaKind, mongoKind string
	if in.leaseFingerprint != "" {
		scyllaKind, mongoKind = scyllaCheckpointCommand, mongoCheckpointCommand
	}
	return receipts.taskCommandReceiptArgs(key, in.kind, scyllaKind, mongoKind, owner)
}

func (in runtimeTaskWrite) decodeReceipt(prior taskCommandReceipt) (storage.RuntimeTask, error) {
	var out storage.RuntimeTask
	expected := in.fingerprint
	if prior.origin == taskReceiptScylla || prior.origin == taskReceiptMongo {
		expected = in.leaseFingerprint
	}
	if prior.fingerprint != expected {
		return out, claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	if prior.origin == taskReceiptSQLite {
		out.ImportedResponse = prior.body
		return out, nil
	}
	err := json.Unmarshal(prior.body, &out)
	return out, err
}

// Reconcile using the existing authorization fence and a fresh snapshot.
// Only the committed receipt can confirm the original result.
func (s *Schema) reconcileRuntimeTaskWrite(ctx context.Context, in runtimeTaskWrite) (storage.RuntimeTask, error) {
	var out storage.RuntimeTask
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, expires, err := in.authorize(ctx, tx)
		if err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, "SELECT $1::timestamptz > clock_timestamp()", expires).Scan(&active); err != nil {
			return err
		}
		if !active {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: in.kind, RequestID: in.requestID}
		args := in.receiptArgs(commandReceipts{tx: tx, tenant: in.Tenant}, key, actor.Owner)
		prior, found, err := scanTaskCommandReceipt(tx.QueryRow(ctx, findTaskCommandSQL, args...))
		if err != nil {
			return err
		}
		if !found {
			return errUnknownTaskCommit
		}
		out, err = in.decodeReceipt(prior)
		return err
	})
	if err == nil {
		return out, nil
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) {
		switch fault.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return storage.RuntimeTask{}, err
		}
	}
	return storage.RuntimeTask{}, keyedCommandError(in.requestID, errUnknownTaskCommit)
}
