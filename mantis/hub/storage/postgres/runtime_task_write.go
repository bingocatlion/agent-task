// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

type runtimeTaskWrite struct {
	storage.TaskAccess
	requestID, fingerprint, kind string
	leaseFingerprint             string
	ownerOnly                    bool
}

func (s *Schema) writeRuntimeTask(ctx context.Context, in runtimeTaskWrite, apply func(pgx.Tx, storage.RuntimeActor, time.Time) error) (storage.RuntimeTask, error) {
	return s.writeRuntimeTaskOn(ctx, s.pool, in, apply, nil)
}

func (s *Schema) writeRuntimeTaskOn(ctx context.Context, writer *pgxpool.Pool, in runtimeTaskWrite,
	apply func(pgx.Tx, storage.RuntimeActor, time.Time) error, wrapTx func(pgx.Tx) pgx.Tx,
) (storage.RuntimeTask, error) {
	return s.writeRuntimeTaskWithProjection(ctx, writer, in, wrapTx,
		func(tx pgx.Tx, actor storage.RuntimeActor, now time.Time) (storage.RuntimeTask, error) {
			if err := apply(tx, actor, now); err != nil {
				return storage.RuntimeTask{}, err
			}
			return readTaskInTx(ctx, tx, in.TaskAccess)
		})
}

func (s *Schema) writeRuntimeTaskWithProjection(ctx context.Context, writer *pgxpool.Pool, in runtimeTaskWrite,
	wrapTx func(pgx.Tx) pgx.Tx, mutate func(pgx.Tx, storage.RuntimeActor, time.Time) (storage.RuntimeTask, error),
) (storage.RuntimeTask, error) {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.RuntimeTask{}, err
	}
	var out storage.RuntimeTask
	err := retryTaskTransaction(ctx, func() error {
		var authority pgx.Batch
		var actor storage.RuntimeActor
		var expires time.Time
		authority.BeginTx(pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		authority.Queue(runtimeTaskWriterSQL, in.Tenant, credentialDigest(in.Credential)).QueryRow(func(row pgx.Row) error {
			var err error
			actor, expires, err = in.scanAuthority(ctx, row)
			return err
		})
		var err error
		out, err = withTaskBatchStart(ctx, writer, &authority, func(tx pgx.Tx) (storage.RuntimeTask, error) {
			if wrapTx != nil {
				tx = wrapTx(tx)
			}
			var receipt pgx.Batch
			result, err := in.apply(ctx, tx, actor, expires, &receipt, mutate)
			if err != nil {
				return storage.RuntimeTask{}, taskStatementError(err)
			}
			if err := commitTaskReceipt(ctx, tx, &receipt); err != nil {
				return storage.RuntimeTask{}, err
			}
			return result, nil
		})
		return err
	})
	if in.requestID == "" || !errors.Is(err, errUnknownTaskCommit) {
		return out, err
	}
	if ctx.Err() != nil {
		return storage.RuntimeTask{}, keyedCommandError(in.requestID, err)
	}
	return s.reconcileRuntimeTaskWrite(ctx, in)
}

func (in runtimeTaskWrite) apply(ctx context.Context, tx pgx.Tx, actor storage.RuntimeActor, expires time.Time, receipt *pgx.Batch,
	mutate func(pgx.Tx, storage.RuntimeActor, time.Time) (storage.RuntimeTask, error),
) (storage.RuntimeTask, error) {
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: in.kind, RequestID: in.requestID}
	receipts := commandReceipts{tx: tx, tenant: in.Tenant}
	now, prior, err := in.lockOrReadReceipt(ctx, receipts, key, actor.Owner)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	if !expires.After(now) {
		return storage.RuntimeTask{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	if prior != nil {
		return in.decodeReceipt(*prior)
	}
	out, err := mutate(tx, actor, now)
	if err != nil || in.requestID == "" {
		return out, err
	}
	body, err := json.Marshal(out)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	record := storage.Receipt{Fingerprint: in.fingerprint, Body: body}
	receipt.Queue(insertCommandReceiptSQL, commandReceiptArgs(in.Tenant, key, record)...)
	return out, nil
}

// Materialize the credential fence before looking up the project grant.
// The lateral read takes the same grant lock used by other runtime commands.
const runtimeTaskWriterSQL = `WITH credential(id,expires_at,channel,project_id,permission_policy,name,token_id) AS MATERIALIZED (
	SELECT ` + lockedAgentCredentialColumns + `,a.name,t.token_id` + lockedAgentCredentialSource + `
), actor AS MATERIALIZED (
	SELECT c.*,EXISTS(SELECT 1 FROM mantis.runtime_owners o
		WHERE (o.tenant_id,o.agent_id,o.token_id)=($1,c.id,c.token_id)) AS is_owner
	FROM credential c
)
SELECT a.id,a.name,a.expires_at,a.channel,a.project_id,a.permission_policy,a.is_owner,g.scope,g.reviewer
FROM actor a LEFT JOIN LATERAL (
	SELECT g.scope,g.reviewer FROM mantis.project_grants g
	WHERE NOT a.is_owner AND (g.tenant_id,g.agent_id,g.project_id)=($1,a.id,a.project_id)
		AND g.enabled AND NOT g.is_owner FOR SHARE OF g
) g ON true`

func (in runtimeTaskWrite) authorize(ctx context.Context, tx pgx.Tx) (storage.RuntimeActor, time.Time, error) {
	return in.scanAuthority(ctx, tx.QueryRow(ctx, runtimeTaskWriterSQL, in.Tenant, credentialDigest(in.Credential)))
}

func (in runtimeTaskWrite) scanAuthority(ctx context.Context, row pgx.Row) (storage.RuntimeActor, time.Time, error) {
	var actor storage.RuntimeActor
	var expires time.Time
	var channel, project string
	var scope *string
	var reviewer *bool
	err := row.Scan(
		&actor.ID, &actor.Name, &expires, &channel, &project, &actor.CredentialPolicy, &actor.Owner, &scope, &reviewer)
	if err := checkLockedAgentCredential(ctx, err, channel, actor.CredentialPolicy, project, false); err != nil {
		return storage.RuntimeActor{}, time.Time{}, err
	}
	if actor.Owner {
		actor.Scope = "admin"
		return actor, expires, nil
	}
	if scope == nil {
		return storage.RuntimeActor{}, time.Time{}, claimFault("UNAUTHORIZED", "An active project grant is required.")
	}
	actor.Project, actor.Scope, actor.Reviewer = project, *scope, *reviewer
	if in.ownerOnly || actor.Project != in.Project || actor.Scope == "read" || actor.Reviewer {
		return storage.RuntimeActor{}, time.Time{}, claimFault("FORBIDDEN", "Write permission is required for this task command.")
	}
	return actor, expires, nil
}

func (in runtimeTaskWrite) lockOrReadReceipt(ctx context.Context, receipts commandReceipts, key storage.CommandKey, owner bool) (time.Time, *taskCommandReceipt, error) {
	tx := receipts.tx
	if in.requestID == "" {
		_, now, err := lockTaskProject(ctx, tx, in.ProjectKey)
		return now, nil, err
	}
	return lockTaskProjectOrReadReceipt(ctx, tx, in.ProjectKey, in.receiptArgs(receipts, key, owner))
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
