// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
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
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.RuntimeTask{}, err
	}
	var out storage.RuntimeTask
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, expires, err := lookupRuntimeActor(ctx, tx, in.Tenant, in.Credential)
		if err != nil {
			return err
		}
		if !actor.Owner && (in.ownerOnly || actor.Project != in.Project || actor.Scope == "read" || actor.Reviewer) {
			return claimFault("FORBIDDEN", "Write permission is required for this task command.")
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
			var scyllaKind, mongoKind string
			if in.leaseFingerprint != "" {
				scyllaKind, mongoKind = scyllaCheckpointCommand, mongoCheckpointCommand
			}
			prior, exists, err := receipts.findTaskCommand(ctx, key, in.kind, scyllaKind, mongoKind, actor.Owner)
			if err != nil {
				return err
			}
			if exists {
				expected := in.fingerprint
				if prior.origin == taskReceiptScylla || prior.origin == taskReceiptMongo {
					expected = in.leaseFingerprint
				}
				if prior.fingerprint != expected {
					return claimFault("CONFLICT", "Request ID was already used with different command parameters.")
				}
				if prior.origin == taskReceiptSQLite {
					out.ImportedResponse = prior.body
					return nil
				}
				return json.Unmarshal(prior.body, &out)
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
	return out, keyedCommandError(in.requestID, err)
}
