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
	var archived cutoverHandoff
	err = taskCommand(ctx, p.pool, func(tx pgx.Tx) error {
		agent, expiry, err := lockClaimActor(ctx, tx, in.ProjectKey, digest)
		if err != nil {
			return err
		}
		authority, err := lockHandoffAuthority(ctx, tx, in, agent, expiry)
		archived = authority.archived
		if err != nil || len(archived.body) != 0 {
			return err
		}
		result, err = recordHandoff(ctx, tx, in, agent, fingerprint, snapshot, authority)
		return err
	})
	if err != nil {
		return storage.TaskHandoffResult{}, keyedCommandError(in.RequestID, err)
	}
	result.ImportedResponse = archived.body
	result.NextLeaseLost = archived.nextState == "lost"
	if !in.ClaimNext || archived.nextState == "empty" || archived.nextState == "lost" {
		return result, nil
	}
	// A follow-up can be retried independently once the handoff is durable.
	err = taskCommand(ctx, p.pool, func(tx pgx.Tx) error {
		next, lost, err := resolveHandoffNext(ctx, tx, in, digest, fingerprint, archived.nextState == "sealed")
		result.Next, result.NextLeaseLost = next, lost
		return err
	})
	if err != nil {
		return storage.TaskHandoffResult{}, keyedCommandError(in.RequestID, err)
	}
	return result, nil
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
	if err := completeHandoff(ctx, tx, in, agent, snapshot, authority.now, &result); err != nil {
		return result, err
	}
	body, err := json.Marshal(result)
	if err != nil {
		return result, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: agent, Kind: "task-handoff", RequestID: in.RequestID}
	return result, (commandReceipts{tx: tx, tenant: in.Tenant}).Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, Body: body})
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

// completeHandoff batches the task state, optional checkpoint, event and review provenance.
func completeHandoff(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, agent string, snapshot []byte, now time.Time, result *storage.TaskHandoffResult) error {
	var batch pgx.Batch
	batch.Queue(`UPDATE mantis.tasks AS t SET status=$4,submitted_by=CASE WHEN $4='review' THEN $5 ELSE submitted_by END,holder_id=NULL,claim_digest=NULL,
		lease_until=NULL,version=version+1,submission_revision=submission_revision+CASE WHEN $4='review' THEN 1 ELSE 0 END
		WHERE `+taskPointPredicate+` AND `+noOccupation+` RETURNING id,status,version,submission_revision`,
		in.Tenant, in.Project, in.TaskID, in.ToStatus, agent).QueryRow(func(row pgx.Row) error {
		err := row.Scan(&result.TaskID, &result.Status, &result.Version, &result.SubmissionRevision)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("NOT_CLAIMABLE", "Reconcile the active execution before moving this task.")
		}
		return err
	})
	if snapshot != nil {
		batch.Queue(saveTaskCheckpointSQL, in.Tenant, in.Project, in.TaskID, agent, snapshot, now)
	}
	batch.Queue(appendLifecycleNoteSQL, in.Tenant, in.Project, in.TaskID, agent, "task_handoff", in.ToStatus, now, "handoff", in.Note)
	batch.Queue(readTaskCheckpointSQL, in.Tenant, in.Project, in.TaskID).QueryRow(func(row pgx.Row) error {
		var err error
		result.Checkpoint, err = scanTaskCheckpoint(row)
		return err
	})
	if in.ToStatus == "review" {
		batch.Queue(mongoReturnSubmissionCredentialSQL, in.Tenant, in.Project, in.TaskID, nil, agent, credentialDigest(in.Credential)).
			QueryRow(checkMongoReturnSubmissionCredential)
	}
	return tx.SendBatch(ctx, &batch).Close()
}

func resolveHandoffNext(ctx context.Context, tx pgx.Tx, in storage.TaskHandoff, digest, fingerprint string, requireImported bool) (*storage.TaskLease, bool, error) {
	agent, policy, now, err := lockAuthorizedTaskProject(ctx, tx, in.ProjectKey, digest)
	if err != nil {
		return nil, false, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: agent, Kind: "handoff-next", RequestID: in.RequestID}
	cmd := storage.TaskClaimCommand{ProjectKey: in.ProjectKey, Labels: []string{}, Credential: in.Credential, SQLiteInputSHA256: in.SQLiteInputSHA256}
	next, err := resolveClaimReceipt(ctx, tx, cmd, key, policy, digest, fingerprint, now, requireImported)
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && fault.Code == "LEASE_LOST" {
		return nil, true, nil
	}
	return next, false, err
}
