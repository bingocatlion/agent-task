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
		_, now, err := lockTaskProject(ctx, tx, in.ProjectKey)
		if err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}

		key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: in.kind, RequestID: in.requestID}
		receipts := commandReceipts{tx: tx, tenant: in.Tenant}
		if in.requestID != "" {
			prior, found, err := in.readReceipt(ctx, receipts, key, actor.Owner)
			if err != nil || found {
				out = prior
				return err
			}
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

func (in runtimeTaskWrite) readReceipt(ctx context.Context, receipts commandReceipts, key storage.CommandKey, owner bool) (storage.RuntimeTask, bool, error) {
	var out storage.RuntimeTask
	var scyllaKind, mongoKind string
	if in.leaseFingerprint != "" {
		scyllaKind, mongoKind = scyllaCheckpointCommand, mongoCheckpointCommand
	}
	prior, found, err := receipts.findTaskCommand(ctx, key, in.kind, scyllaKind, mongoKind, owner)
	if err != nil || !found {
		return out, found, err
	}
	expected := in.fingerprint
	if prior.origin == taskReceiptScylla || prior.origin == taskReceiptMongo {
		expected = in.leaseFingerprint
	}
	if prior.fingerprint != expected {
		return out, false, claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	if prior.origin == taskReceiptSQLite {
		out.ImportedResponse = prior.body
		return out, true, nil
	}
	err = json.Unmarshal(prior.body, &out)
	return out, true, err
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
		var found bool
		out, found, err = in.readReceipt(ctx, commandReceipts{tx: tx, tenant: in.Tenant}, key, actor.Owner)
		if err == nil && !found {
			return errUnknownTaskCommit
		}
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
