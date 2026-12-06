// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (p *taskStore) Handoff(ctx context.Context, in storage.TaskHandoff) (storage.TaskHandoffResult, error) {
	return p.handoffOn(ctx, p.pool, p.pool, in)
}

func (p *taskStore) handoffOn(ctx context.Context, writer, continuation transactionStarter, in storage.TaskHandoff) (storage.TaskHandoffResult, error) {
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
	type confirmation struct {
		result    storage.TaskHandoffResult
		nextState string
	}
	apply := func(tx pgx.Tx, readbackOnly bool) (confirmation, error) {
		agent, expiry, err := lockClaimActor(ctx, tx, in.ProjectKey, digest)
		if err != nil {
			return confirmation{}, err
		}
		authority, err := lockHandoffAuthority(ctx, tx, in, agent, expiry)
		if err != nil {
			return confirmation{}, err
		}
		archived := authority.archived
		if len(archived.body) != 0 {
			return confirmation{result: storage.TaskHandoffResult{ImportedResponse: archived.body, NextLeaseLost: archived.nextState == "lost"},
				nextState: archived.nextState}, nil
		}
		if readbackOnly && authority.prior == nil {
			return confirmation{}, errUnknownTaskCommit
		}
		result, err := recordHandoff(ctx, tx, in, agent, fingerprint, snapshot, authority)
		return confirmation{result: result}, err
	}
	var confirmed confirmation
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		confirmed, err = apply(tx, false)
		return err
	})
	confirmed, err = recoverTaskCommandReceipt(ctx, p.pool, in.RequestID, confirmed, err, func(tx pgx.Tx) (confirmation, error) {
		return apply(tx, true)
	})
	if err != nil {
		return storage.TaskHandoffResult{}, err
	}
	if !in.ClaimNext || confirmed.nextState == "empty" || confirmed.nextState == "lost" {
		return confirmed.result, nil
	}
	// A follow-up can be retried independently once the handoff is durable.
	applyNext := func(tx pgx.Tx, readbackOnly bool) (storage.TaskHandoffResult, error) {
		next, lost, err := resolveHandoffNext(ctx, tx, in, digest, fingerprint, confirmed.nextState == "sealed", readbackOnly)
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

func recordHandoff(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, agent, fingerprint string, snapshot []byte, authority handoffAuthority) (storage.TaskHandoffResult, error) {
	var result storage.TaskHandoffResult
	if prior := authority.prior; prior != nil {
		if prior.Fingerprint != fingerprint {
			return result, claimFault("CONFLICT", "Request ID was used for a different handoff.")
		}
		err := json.Unmarshal(prior.Body, &result)
		return result, err
	}
	if err := checkActiveLease(authority.active); err != nil {
		return result, err
	}
	err := completeHandoff(ctx, tx, in, agent, fingerprint, snapshot, authority.now, &result)
	return result, err
}

// Only an activated MongoDB cutover needs provenance. The updated task row
// supplies the revision when the statements are sent together in a batch.
const mongoReturnSubmissionCredentialSQL = `WITH source AS (
		SELECT tenant_id FROM mantis.cutover_target_stage
		WHERE tenant_id=$1 AND activated_at IS NOT NULL AND mongo_source_id IS NOT NULL
	), recorded AS (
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

// saveHandoffReceiptSQL records the response from the updated task and checkpoint.
// Its JSON fields match storage.TaskHandoffResult and storage.TaskCheckpoint.
const saveHandoffReceiptSQL = `INSERT INTO mantis.command_receipts
	(tenant_id,project_id,principal_id,kind,request_id,fingerprint,body)
	SELECT t.tenant_id,t.project_id,$4,'task-handoff',$5,$6,
		convert_to((jsonb_build_object(
			'TaskID',t.id,'Status',t.status,'Version',t.version,
			'Checkpoint',CASE WHEN c.task_id IS NOT NULL THEN jsonb_build_object(
				'author',c.author_id,'snapshot',c.payload,
				'saved_at',to_char(c.saved_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
			) END,'Next',NULL,'NextLeaseLost',false
		) || CASE WHEN t.submission_revision=0 THEN '{}'::jsonb
			ELSE jsonb_build_object('SubmissionRevision',t.submission_revision) END)::text,'UTF8')
	FROM mantis.tasks t LEFT JOIN mantis.task_checkpoints c
		ON (c.tenant_id,c.project_id,c.task_id)=(t.tenant_id,t.project_id,t.id)
	WHERE ` + taskPointPredicate + ` RETURNING body`

// completeHandoff batches task state, evidence, review provenance and the receipt.
func completeHandoff(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, agent, fingerprint string, snapshot []byte, now time.Time, result *storage.TaskHandoffResult) error {
	var batch pgx.Batch
	batch.Queue(`UPDATE mantis.tasks AS t SET status=$4,submitted_by=CASE WHEN $4='review' THEN $5 ELSE submitted_by END,holder_id=NULL,claim_digest=NULL,
		lease_until=NULL,version=version+1,submission_revision=submission_revision+CASE WHEN $4='review' THEN 1 ELSE 0 END
		WHERE `+taskPointPredicate+` AND `+noOccupation+` RETURNING id`,
		in.Tenant, in.Project, in.TaskID, in.ToStatus, agent).QueryRow(func(row pgx.Row) error {
		var id string
		err := row.Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("NOT_CLAIMABLE", "Reconcile the active execution before moving this task.")
		}
		return err
	})
	if snapshot != nil {
		batch.Queue(saveTaskCheckpointSQL, in.Tenant, in.Project, in.TaskID, agent, snapshot, now)
	}
	batch.Queue(appendLifecycleNoteSQL, in.Tenant, in.Project, in.TaskID, agent, "task_handoff", in.ToStatus, now, "handoff", in.Note)
	if in.ToStatus == "review" {
		batch.Queue(mongoReturnSubmissionCredentialSQL, in.Tenant, in.Project, in.TaskID, nil, agent, credentialDigest(in.Credential)).
			QueryRow(checkMongoReturnSubmissionCredential)
	}
	batch.Queue(saveHandoffReceiptSQL, in.Tenant, in.Project, in.TaskID, agent, in.RequestID, fingerprint).QueryRow(func(row pgx.Row) error {
		var body []byte
		if err := row.Scan(&body); err != nil {
			return err
		}
		return json.Unmarshal(body, result)
	})
	return tx.SendBatch(ctx, &batch).Close()
}

func resolveHandoffNext(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, digest, fingerprint string, requireImported, readbackOnly bool) (*storage.TaskLease, bool, error) {
	agent, expires, err := lockClaimActor(ctx, tx, in.ProjectKey, digest)
	if err != nil {
		return nil, false, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: agent, Kind: "handoff-next", RequestID: in.RequestID}
	cmd := storage.TaskClaimCommand{ProjectKey: in.ProjectKey, Labels: []string{}, Credential: in.Credential, SQLiteInputSHA256: in.SQLiteInputSHA256}
	next, err := resolveClaimReceipt(ctx, tx, cmd, key, digest, fingerprint, expires, requireImported, readbackOnly)
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && fault.Code == "LEASE_LOST" {
		return nil, true, nil
	}
	return next, false, err
}
