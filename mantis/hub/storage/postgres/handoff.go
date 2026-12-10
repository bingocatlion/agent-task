// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (p *taskStore) Handoff(ctx context.Context, in storage.TaskHandoff) (storage.TaskHandoffResult, error) {
	return p.handoffOn(ctx, p.writeHandoff, p.pool, in)
}

type handoffWriter func(context.Context, storage.TaskHandoff, string, string, []byte) (handoffConfirmation, error)

func (p *taskStore) writeHandoff(ctx context.Context, in storage.TaskHandoff, digest, fingerprint string, snapshot []byte) (handoffConfirmation, error) {
	var out handoffConfirmation
	err := retryTaskTransaction(ctx, func() error {
		var authority pgx.Batch
		authority.BeginTx(pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		var agent string
		var expiry time.Time
		var active bool
		var prior handoffReceipt
		authority.Queue(handoffActorReceiptSQL, in.Tenant, digest, in.Project, in.RequestID).QueryRow(func(row pgx.Row) error {
			var err error
			agent, expiry, _, err = scanClaimActor(ctx, in.Project, row, append([]any{&active}, prior.columns()...)...)
			return err
		})
		var err error
		out, err = withTaskBatchStart(ctx, p.pool, &authority, func(tx pgx.Tx) (handoffConfirmation, error) {
			if !active {
				return handoffConfirmation{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
			}
			if prior.exists() {
				return prior.confirm(in, fingerprint)
			}
			// A peer may have committed since the initial read. The writing
			// statement checks the same receipt again after acquiring the lock.
			return commitHandoffBatch(ctx, tx, in, agent, expiry, digest, fingerprint, snapshot)
		})
		return err
	})
	return out, err
}

func (p *taskStore) handoffOn(ctx context.Context, write handoffWriter, continuation transactionStarter, in storage.TaskHandoff) (storage.TaskHandoffResult, error) {
	ctx = storage.WithTaskHandoffOperation(ctx, in.Project, in.TaskID, in.ClaimNext, in.Snapshot != nil)
	var result storage.TaskHandoffResult
	if err := validateActiveTask(in.ActiveTaskLease); err != nil {
		return result, err
	}
	if !identifier.MatchString(in.RequestID) || !validTaskText(in.Note) || strings.TrimSpace(in.Note) == "" || len(in.Note) > 16*1024 ||
		(in.ToStatus != "review" && in.ToStatus != "blocked" && in.ToStatus != "todo") {
		return result, claimFault("VALIDATION", "Supply a request ID, note and a review, blocked, or todo target.")
	}
	var snapshot []byte
	if in.Snapshot != nil {
		payload, err := encodeCheckpoint(*in.Snapshot)
		if err != nil {
			return result, err
		}
		snapshot = payload
	}
	fingerprint, err := in.ReceiptFingerprint()
	if err != nil {
		return result, err
	}
	digest := credentialDigest(in.Credential)
	confirmed, err := write(ctx, in, digest, fingerprint, snapshot)
	readback := func(tx pgx.Tx) (handoffConfirmation, error) {
		agent, expiry, err := lockClaimActor(ctx, tx, in.ProjectKey, digest)
		if err != nil {
			return handoffConfirmation{}, err
		}
		return readHandoff(ctx, tx, in, agent, expiry, fingerprint)
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && fault.Code == "STORAGE_FROZEN" {
		// Statement-wide write fences also reject updates that match no rows.
		// A fenced database can still serve an existing handoff receipt.
		readErr := taskCommandWithIsolation(ctx, p.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
			var err error
			confirmed, err = readback(tx)
			return err
		})
		if !errors.Is(readErr, errUnknownTaskCommit) {
			err = readErr
		}
	}
	confirmed, err = recoverTaskCommandReceipt(ctx, p.pool, in.RequestID, confirmed, err, readback)
	if err != nil {
		return storage.TaskHandoffResult{}, err
	}
	if !in.ClaimNext || confirmed.nextState == "empty" || confirmed.nextState == "lost" {
		return confirmed.result, nil
	}
	// A follow-up can be retried independently once the handoff is durable.
	applyNext := func(tx pgx.Tx, readbackOnly bool) (storage.TaskHandoffResult, error) {
		next, lost, err := resolveHandoffNext(ctx, tx, in, digest, fingerprint, confirmed.nextState == "sealed", readbackOnly, confirmed.replayed)
		if err != nil {
			return storage.TaskHandoffResult{}, err
		}
		out := confirmed.result
		out.Next, out.NextLeaseLost = next, lost
		return out, nil
	}
	err = taskCommand(ctx, continuation, func(tx pgx.Tx) error {
		var err error
		result, err = applyNext(tx, false)
		return err
	})
	return recoverTaskCommandReceipt(ctx, p.pool, in.RequestID, result, err, func(tx pgx.Tx) (storage.TaskHandoffResult, error) {
		return applyNext(tx, true)
	})
}

// Only an activated MongoDB cutover needs provenance for native submissions.
const mongoReturnSubmissionSourceSQL = `SELECT tenant_id FROM mantis.cutover_target_stage
	WHERE tenant_id=$1 AND activated_at IS NOT NULL AND mongo_source_id IS NOT NULL`

const mongoReturnSubmissionCredentialSQL = `WITH source AS (` + mongoReturnSubmissionSourceSQL + `), recorded AS (
		INSERT INTO mantis.scylla_task_credential_provenance (tenant_id,project_id,task_id,submission_revision,kind,token_id)
		SELECT t.tenant_id,t.project_id,t.id,t.submission_revision,'submission',token.token_id
		FROM mantis.tasks t JOIN source s USING (tenant_id)
		JOIN mantis.agent_tokens token ON token.tenant_id=t.tenant_id AND token.agent_id=$5 AND token.token_hash=$6
		WHERE ` + taskPointPredicate + ` AND t.status='review' AND t.submitted_by=$5
			AND ($4::bigint IS NULL OR t.submission_revision=$4)
		RETURNING 1
	) SELECT (EXISTS (SELECT 1 FROM source)) = (EXISTS (SELECT 1 FROM recorded))`

func saveMongoReturnSubmissionCredential(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, agent, digest string, revision int64) error {
	row := tx.QueryRow(ctx, mongoReturnSubmissionCredentialSQL, in.Tenant, in.Project, in.TaskID, revision, agent, digest)
	return checkMongoReturnSubmissionCredential(row)
}

func checkMongoReturnSubmissionCredential(row pgx.Row) error {
	var complete bool
	err := row.Scan(&complete)
	if err == nil && !complete {
		return errors.New("review submission is missing its authenticated credential")
	}
	return err
}

func resolveHandoffNext(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, digest, fingerprint string, requireImported, readbackOnly, replayed bool) (*storage.TaskLease, bool, error) {
	agent, expires, err := lockClaimActor(ctx, tx, in.ProjectKey, digest)
	if err != nil {
		return nil, false, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: agent, Kind: "handoff-next", RequestID: in.RequestID}
	cmd := storage.TaskClaimCommand{ProjectKey: in.ProjectKey, Labels: []string{}, Credential: in.Credential, SQLiteInputSHA256: in.SQLiteInputSHA256}
	var next *storage.TaskLease
	if readbackOnly || replayed {
		next, err = resolveClaimReceipt(ctx, tx, cmd, key, digest, fingerprint, expires, requireImported, true, nil)
	}
	if !readbackOnly && (!replayed || errors.Is(err, errUnknownTaskCommit)) {
		next, err = resolveClaimReceipt(ctx, tx, cmd, key, digest, fingerprint, expires, requireImported, false, nil)
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && fault.Code == "LEASE_LOST" {
		return nil, true, nil
	}
	return next, false, err
}
