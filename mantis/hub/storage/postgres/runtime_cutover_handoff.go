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

type handoffConfirmation struct {
	result    storage.TaskHandoffResult
	nextState string
	replayed  bool
}

// SQLite deduplicates handoffs per Agent across projects. Its archived
// receipt takes precedence over a project-scoped native receipt.
const handoffReceiptLookupSQL = `SELECT project_id,task_id,fingerprint,convert_to(body::text,'UTF8') AS body,next_state,true AS imported
	FROM mantis.cutover_handoff_receipts WHERE tenant_id=receipt_key.tenant AND principal_id=receipt_key.principal AND request_id=receipt_key.request
	UNION ALL
	SELECT project_id,'',fingerprint,body,'',false FROM mantis.command_receipts
	WHERE tenant_id=receipt_key.tenant AND principal_id=receipt_key.principal AND request_id=receipt_key.request
		AND project_id=receipt_key.project AND kind='task-handoff'
	ORDER BY imported DESC LIMIT 1`

const handoffAuthoritySQL = `WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS at),
	prior AS MATERIALIZED (
		SELECT prior.* FROM (VALUES ($1::text,$2::text,$4::text,$8::text)) AS receipt_key(tenant,project,principal,request)
		CROSS JOIN LATERAL (` + handoffReceiptLookupSQL + `) prior
	),
	authority AS MATERIALIZED (
		SELECT $7::timestamptz>observed.at AS credential_active,
			EXISTS(SELECT 1 FROM mantis.tasks t WHERE ` + activeLeasePredicate + ` AND lease_until>observed.at) AS lease_active
		FROM observed
	)`

const handoffPriorColumnsSQL = `COALESCE(prior.project_id,''),COALESCE(prior.task_id,''),COALESCE(prior.fingerprint,''),prior.body,
	COALESCE(prior.next_state,''),COALESCE(prior.imported,false)`

const handoffActorReceiptSQL = `WITH actor AS MATERIALIZED (` + claimActorSQL + `),
	receipt_key(tenant,project,principal,request) AS MATERIALIZED (SELECT $1::text,$3::text,id,$4::text FROM actor)
	SELECT actor.*,actor.expires_at>clock_timestamp(),` + handoffPriorColumnsSQL + `
	FROM actor JOIN receipt_key ON receipt_key.principal=actor.id
	LEFT JOIN LATERAL (` + handoffReceiptLookupSQL + `) prior ON true`

const readHandoffSQL = handoffAuthoritySQL + `
	SELECT authority.credential_active,authority.lease_active,true,` + handoffPriorColumnsSQL + `,NULL::bytea
	FROM authority LEFT JOIN prior ON true`

// Take a fresh snapshot after locking the project and write only when the
// original request has no receipt and still holds the active lease.
const applyHandoffSQL = handoffAuthoritySQL + `, updated AS (
		UPDATE mantis.tasks AS t SET status=$10,submitted_by=CASE WHEN $10='review' THEN $4 ELSE submitted_by END,
			holder_id=NULL,claim_digest=NULL,lease_until=NULL,version=version+1,
			submission_revision=submission_revision+CASE WHEN $10='review' THEN 1 ELSE 0 END
		FROM authority WHERE ` + taskPointPredicate + ` AND authority.credential_active AND authority.lease_active
			AND NOT EXISTS(SELECT 1 FROM prior) AND ` + noOccupation + `
		RETURNING t.id,t.status,t.version,t.submission_revision
	), saved AS (
		INSERT INTO mantis.task_checkpoints(tenant_id,project_id,task_id,author_id,payload,saved_at)
		SELECT $1,$2,updated.id,$4,$11::jsonb,observed.at FROM updated CROSS JOIN observed
		WHERE $11::jsonb IS NOT NULL ` + checkpointConflictSQL + ` RETURNING author_id,payload,saved_at
	), advanced AS (
		UPDATE mantis.projects SET event_cursor=event_cursor+1
		WHERE tenant_id=$1 AND id=$2 AND EXISTS(SELECT 1 FROM updated) RETURNING event_cursor
	), event AS (
		INSERT INTO mantis.project_events(tenant_id,project_id,cursor,task_id,actor,kind,status,created_at)
		SELECT $1,$2,advanced.event_cursor,updated.id,$4,'task_handoff',updated.status,observed.at
		FROM advanced CROSS JOIN updated CROSS JOIN observed RETURNING cursor,task_id,created_at
	), note AS (
		INSERT INTO mantis.task_notes(tenant_id,project_id,event_cursor,task_id,author,kind,body,created_at)
		SELECT $1,$2,event.cursor,event.task_id,$4,'handoff',$12,event.created_at FROM event
	), source AS MATERIALIZED (` + mongoReturnSubmissionSourceSQL + ` AND EXISTS(SELECT 1 FROM updated WHERE status='review')
	), provenance AS (
		INSERT INTO mantis.scylla_task_credential_provenance (tenant_id,project_id,task_id,submission_revision,kind,token_id)
		SELECT source.tenant_id,$2,updated.id,updated.submission_revision,'submission',token.token_id
		FROM updated CROSS JOIN source
		JOIN mantis.agent_tokens token ON token.tenant_id=source.tenant_id AND token.agent_id=$4 AND token.token_hash=$13
		RETURNING 1
	), provenance_status AS MATERIALIZED (
		SELECT (EXISTS(SELECT 1 FROM source))=(EXISTS(SELECT 1 FROM provenance)) AS complete
	), checkpoint AS (
		SELECT author_id,payload,saved_at FROM saved
		UNION ALL
		SELECT c.author_id,c.payload,c.saved_at FROM mantis.task_checkpoints c
		WHERE (c.tenant_id,c.project_id,c.task_id)=($1,$2,$3) AND $11::jsonb IS NULL
			AND EXISTS(SELECT 1 FROM updated)
	), recorded AS (
		INSERT INTO mantis.command_receipts(tenant_id,project_id,principal_id,kind,request_id,fingerprint,body)
		SELECT $1,$2,$4,'task-handoff',$8,$9,
			CASE WHEN provenance_status.complete THEN convert_to((jsonb_build_object(
				'TaskID',updated.id,'Status',updated.status,'Version',updated.version,
				'Checkpoint',CASE WHEN checkpoint.author_id IS NOT NULL THEN jsonb_build_object(
					'author',checkpoint.author_id,'snapshot',checkpoint.payload,
					'saved_at',to_char(checkpoint.saved_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
				) END,'Next',NULL,'NextLeaseLost',false
			) || CASE WHEN updated.submission_revision=0 THEN '{}'::jsonb
				ELSE jsonb_build_object('SubmissionRevision',updated.submission_revision) END)::text,'UTF8') END
		FROM updated CROSS JOIN provenance_status LEFT JOIN checkpoint ON true RETURNING body
	)
	SELECT authority.credential_active,authority.lease_active,provenance_status.complete,
		` + handoffPriorColumnsSQL + `,recorded.body
	FROM authority CROSS JOIN provenance_status LEFT JOIN prior ON true LEFT JOIN recorded ON true`

func readHandoff(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, agent string, expiry time.Time,
	fingerprint string,
) (handoffConfirmation, error) {
	row := tx.QueryRow(ctx, readHandoffSQL, in.Tenant, in.Project, in.TaskID, agent,
		credentialDigest(in.ClaimToken), in.LeaseGeneration, expiry, in.RequestID)
	return scanHandoffConfirmation(row, in, fingerprint, true)
}

func commitHandoffBatch(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, agent string, expiry time.Time,
	digest, fingerprint string, snapshot []byte,
) (handoffConfirmation, error) {
	// A required MongoDB provenance row and the handoff receipt must commit
	// together. If provenance is missing, the receipt body violates NOT NULL.
	var batch pgx.Batch
	batch.Queue(projectRowWriteLockSQL, in.Tenant, in.Project)
	batch.Queue(applyHandoffSQL, in.Tenant, in.Project, in.TaskID, agent, credentialDigest(in.ClaimToken), in.LeaseGeneration, expiry,
		in.RequestID, fingerprint, in.ToStatus, snapshot, in.Note, digest)
	batch.Queue("commit")
	results := tx.SendBatch(ctx, &batch)
	var project string
	lockErr := results.QueryRow().Scan(&project)
	out, writeErr := scanHandoffConfirmation(results.QueryRow(), in, fingerprint, false)
	if err := finishTaskCommitBatch(results, lockErr, writeErr); err != nil {
		return handoffConfirmation{}, err
	}
	if errors.Is(lockErr, pgx.ErrNoRows) {
		return handoffConfirmation{}, claimFault("NOT_FOUND", "Project not found.")
	}
	var fault *storage.TaskClaimError
	if lockErr != nil || (writeErr != nil && !errors.As(writeErr, &fault)) {
		return handoffConfirmation{}, errUnknownTaskCommit
	}
	return out, writeErr
}

func scanHandoffConfirmation(row pgx.Row, in storage.TaskHandoff, fingerprint string, readbackOnly bool) (handoffConfirmation, error) {
	var out handoffConfirmation
	var credentialActive, leaseActive, provenanceComplete bool
	var prior handoffReceipt
	var recorded []byte
	columns := append([]any{&credentialActive, &leaseActive, &provenanceComplete}, prior.columns()...)
	if err := row.Scan(append(columns, &recorded)...); err != nil {
		return out, err
	}
	if !credentialActive {
		return out, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	if prior.exists() {
		return prior.confirm(in, fingerprint)
	}
	if readbackOnly {
		return out, errUnknownTaskCommit
	}
	if err := checkActiveLease(leaseActive); err != nil {
		return out, err
	}
	if !provenanceComplete {
		return out, errors.New("review submission is missing its authenticated credential")
	}
	if recorded == nil {
		return out, claimFault("NOT_CLAIMABLE", "Reconcile the active execution before moving this task.")
	}
	err := json.Unmarshal(recorded, &out.result)
	return out, err
}

type handoffReceipt struct {
	project, task, fingerprint string
	body                       []byte
	nextState                  string
	imported                   bool
}

func (r *handoffReceipt) columns() []any {
	return []any{&r.project, &r.task, &r.fingerprint, &r.body, &r.nextState, &r.imported}
}

func (r handoffReceipt) exists() bool { return r.imported || r.body != nil }

func (r handoffReceipt) confirm(in storage.TaskHandoff, fingerprint string) (handoffConfirmation, error) {
	var out handoffConfirmation
	if r.imported {
		if r.project != in.Project || r.task != in.TaskID || r.fingerprint != in.SQLiteInputSHA256 {
			return out, claimFault("CONFLICT", "Request ID was used for a different handoff.")
		}
		out.result.ImportedResponse, out.result.NextLeaseLost, out.nextState = r.body, r.nextState == "lost", r.nextState
	} else {
		if r.fingerprint != fingerprint {
			return out, claimFault("CONFLICT", "Request ID was used for a different handoff.")
		}
		if err := json.Unmarshal(r.body, &out.result); err != nil {
			return out, err
		}
	}
	out.replayed = true
	return out, nil
}
