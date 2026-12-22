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

const questionWriterCredential = `a.disabled_at IS NULL AND g.enabled AND NOT g.is_owner AND NOT g.reviewer
	AND g.scope IN ('write','admin') AND c.revoked_at IS NULL
	AND COALESCE(c.project_id,a.home_project)=q.project_id AND ` + managedConsoleSubjectDeadlineSQL + `>$3`

const questionCredentials = `mantis.agents a JOIN mantis.project_grants g
	ON (g.tenant_id,g.agent_id)=(a.tenant_id,a.id)
	JOIN mantis.agent_tokens c ON (c.tenant_id,c.agent_id)=(a.tenant_id,a.id)` + managedConsoleCredentialReadJoins + `
	WHERE (a.tenant_id,g.project_id)=(q.tenant_id,q.project_id) AND ` + questionWriterCredential

const questionRecipientCredential = ` AND a.id=q.recipient_id AND
	(c.permission_policy='' OR EXISTS (SELECT 1 FROM jsonb_array_elements(NULLIF(c.permission_policy,'')::jsonb) p
		WHERE p->>'resource'='task' AND p->>'resource_id'=q.task_id AND p->>'action'='` + storage.CredentialTaskAnswer + `'
		AND (c.channel='both' OR p->>'channel' IN ('both',c.channel))))`

const taskQuestionIsLive = `t.status='doing' AND t.attempt=q.attempt AND t.lease_generation=q.lease_generation
	AND t.holder_id=q.author_id AND t.lease_until>$3
	AND EXISTS (SELECT 1 FROM mantis.session_instances i
		WHERE (i.tenant_id,i.project_id,i.agent_id,i.session_id)=(q.tenant_id,q.project_id,q.author_id,q.session_id) AND i.exited_at IS NULL)
	AND EXISTS (SELECT 1 FROM ` + questionCredentials + ` AND a.id=q.author_id)
	AND (q.recipient_id='owner' OR EXISTS (SELECT 1 FROM ` + questionCredentials + questionRecipientCredential + `))`

const taskQuestionFrom = ` FROM mantis.task_questions q JOIN mantis.tasks t
	ON (t.tenant_id,t.project_id,t.id)=(q.tenant_id,q.project_id,q.task_id) `
const taskQuestionSummary = `q.id,q.project_id,q.task_id,q.attempt,q.lease_generation,q.author_id,q.session_id,q.recipient_id,q.created_at`

// lockQuestionRecipient holds an eligible responder credential through the ask
// commit, including when this project is a secondary grant for that identity.
func lockQuestionRecipient(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskQuestionDraft, now time.Time) (time.Time, error) {
	if in.RecipientID == "owner" {
		return time.Time{}, nil
	}
	var expires *time.Time
	err := tx.QueryRow(ctx, `WITH q(tenant_id,project_id,task_id,recipient_id) AS (VALUES ($1::text,$2::text,$4::text,$5::text))
		SELECT (SELECT `+managedConsoleSubjectDeadlineSQL+` AS deadline FROM `+questionCredentials+questionRecipientCredential+
		` ORDER BY deadline DESC,c.token_id LIMIT 1 FOR SHARE OF a,g,c) FROM q`,
		in.Tenant, in.Project, now, in.TaskID, in.RecipientID).
		Scan(&expires)
	if err != nil {
		return time.Time{}, err
	}
	if expires == nil {
		return time.Time{}, claimFault("FORBIDDEN", "This recipient cannot respond in the project.")
	}
	return *expires, nil
}

func (s *Schema) AskRuntimeTaskQuestion(ctx context.Context, in storage.RuntimeTaskQuestionDraft) (storage.TaskQuestionReceipt, error) {
	if !identifier.MatchString(in.QuestionID) || !identifier.MatchString(in.RecipientID) || in.ClaimToken == "" {
		return storage.TaskQuestionReceipt{}, claimFault("VALIDATION", "Supply a question, a recipient and a claim credential.")
	}
	return s.writeRuntimeQuestion(ctx, in.RuntimeTaskQuestionWrite, storage.AskTaskQuestionCommand, storage.CredentialTaskAsk,
		func(tx pgx.Tx, actor storage.RuntimeActor, expires time.Time) (storage.TaskQuestionReceipt, error) {
			if actor.Owner || in.RecipientID == actor.ID {
				return storage.TaskQuestionReceipt{}, claimFault("FORBIDDEN", "Only a registered Agent may ask a different recipient.")
			}
			var session string
			err := tx.QueryRow(ctx, `SELECT session_id FROM mantis.session_instances
				WHERE (tenant_id,project_id,agent_id)=($1,$2,$3) AND exited_at IS NULL FOR SHARE`,
				in.Tenant, in.Project, actor.ID).Scan(&session)
			if errors.Is(err, pgx.ErrNoRows) {
				return storage.TaskQuestionReceipt{}, claimFault("FORBIDDEN", "A live registered session is required for formal questions.")
			}
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			now, err := lockRuntimeQuestionTask(ctx, tx, in.RuntimeTaskQuestionWrite)
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			recipientExpiry, err := lockQuestionRecipient(ctx, tx, in, now)
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			if !expires.After(now) {
				return storage.TaskQuestionReceipt{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
			}
			if !recipientExpiry.IsZero() && !recipientExpiry.After(now) {
				return storage.TaskQuestionReceipt{}, claimFault("FORBIDDEN", "This recipient cannot respond in the project.")
			}
			var valid bool
			err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.tasks t WHERE `+activeLeasePredicate+` AND lease_until>$7 AND attempt=$8)`,
				in.Tenant, in.Project, in.TaskID, actor.ID, credentialDigest(in.ClaimToken), in.LeaseGeneration, now, in.Attempt).Scan(&valid)
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			if err := checkActiveLease(valid); err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			_, err = tx.Exec(ctx, `INSERT INTO mantis.task_questions
				(tenant_id,project_id,id,task_id,attempt,lease_generation,author_id,session_id,recipient_id,body,created_at)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
				in.Tenant, in.Project, in.QuestionID, in.TaskID, in.Attempt, in.LeaseGeneration, actor.ID, session, in.RecipientID, in.Body, now)
			return storage.TaskQuestionReceipt{TaskQuestionAttempt: in.QuestionAttempt(), QuestionID: in.QuestionID, Version: 1}, err
		})
}

func (s *Schema) AnswerRuntimeTaskQuestion(ctx context.Context, in storage.RuntimeTaskQuestionAnswer) (storage.TaskQuestionReceipt, error) {
	if !identifier.MatchString(in.QuestionID) || in.ExpectedVersion <= 0 {
		return storage.TaskQuestionReceipt{}, claimFault("VALIDATION", "Supply the question ID and the version you inspected.")
	}
	return s.writeRuntimeQuestion(ctx, in.RuntimeTaskQuestionWrite, storage.AnswerTaskQuestionCommand, storage.CredentialTaskAnswer,
		func(tx pgx.Tx, actor storage.RuntimeActor, expires time.Time) (storage.TaskQuestionReceipt, error) {
			now, err := lockRuntimeQuestionTask(ctx, tx, in.RuntimeTaskQuestionWrite)
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			if !expires.After(now) {
				return storage.TaskQuestionReceipt{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
			}
			var attempt int
			var generation int64
			var answered, live bool
			err = tx.QueryRow(ctx, `SELECT q.attempt,q.lease_generation,q.answered_at IS NOT NULL,COALESCE((`+taskQuestionIsLive+`),false)`+
				taskQuestionFrom+`WHERE (q.tenant_id,q.project_id,q.task_id,q.id,q.recipient_id)=($1,$2,$4,$5,$6) FOR UPDATE OF q`,
				in.Tenant, in.Project, now, in.TaskID, in.QuestionID, questionRecipient(actor)).Scan(&attempt, &generation, &answered, &live)
			if errors.Is(err, pgx.ErrNoRows) {
				return storage.TaskQuestionReceipt{}, claimFault("NOT_FOUND", "No question assigned to this identity was found.")
			}
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			if attempt != in.Attempt || generation != in.LeaseGeneration || (!answered && !live) {
				return storage.TaskQuestionReceipt{}, claimFault("LEASE_LOST", "The question's task attempt or generation is no longer active.")
			}
			if answered || in.ExpectedVersion != 1 {
				return storage.TaskQuestionReceipt{}, claimFault("CONFLICT", "The question version changed or an answer was already recorded.")
			}
			changed, err := tx.Exec(ctx, `UPDATE mantis.task_questions SET answer=$6,answered_at=$7
				WHERE (tenant_id,project_id,id,attempt,lease_generation)=($1,$2,$3,$4,$5) AND answered_at IS NULL`,
				in.Tenant, in.Project, in.QuestionID, in.Attempt, in.LeaseGeneration, in.Body, now)
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			if changed.RowsAffected() != 1 {
				return storage.TaskQuestionReceipt{}, claimFault("CONFLICT", "The question changed while answering.")
			}
			return storage.TaskQuestionReceipt{TaskQuestionAttempt: in.QuestionAttempt(), QuestionID: in.QuestionID, Version: 2}, nil
		})
}

func questionRecipient(actor storage.RuntimeActor) string {
	if actor.Owner {
		return "owner"
	}
	return actor.ID
}

func lockRuntimeQuestionTask(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskQuestionWrite) (time.Time, error) {
	var now time.Time
	err := tx.QueryRow(ctx, `WITH locked AS MATERIALIZED (`+taskHeartbeatWriteLockSQL+`) SELECT clock_timestamp() FROM locked`,
		in.Tenant, in.Project, in.TaskID).Scan(&now)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, claimFault("NOT_FOUND", "Task not found.")
	}
	return now, err
}

func (s *Schema) writeRuntimeQuestion(ctx context.Context, in storage.RuntimeTaskQuestionWrite, kind, action string,
	write func(pgx.Tx, storage.RuntimeActor, time.Time) (storage.TaskQuestionReceipt, error),
) (storage.TaskQuestionReceipt, error) {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	if in.Attempt <= 0 || in.LeaseGeneration <= 0 || !identifier.MatchString(in.RequestID) || len(in.InputSHA256) != 64 ||
		!storage.ValidTaskText(in.Body) || strings.TrimSpace(in.Body) == "" || len(in.Body) > 16*1024 {
		return storage.TaskQuestionReceipt{}, claimFault("VALIDATION", "Supply the current task attempt, lease generation, text and request ID.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, action)
	authority := runtimeTaskWrite{TaskAccess: in.TaskAccess}
	return runProjectReceiptCommand(ctx, s.pool, s.pool, in.RequestID,
		func(tx pgx.Tx, replayOnly bool) (storage.TaskQuestionReceipt, error) {
			actor, expires, err := authority.authorize(ctx, tx)
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			if kind == storage.AskTaskQuestionCommand && actor.Owner {
				return storage.TaskQuestionReceipt{}, claimFault("FORBIDDEN", "An Agent credential with write access is required.")
			}
			if _, err := projectReceiptCommandClock(ctx, tx, in.ProjectKey, expires, replayOnly); err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			key := storage.CommandKey{Project: in.Project, Principal: questionRecipient(actor), Kind: kind, RequestID: in.RequestID}
			receipts := commandReceipts{tx: tx, tenant: in.Tenant}
			prior, found, err := findJSONCommandReceipt[storage.TaskQuestionReceipt](ctx, receipts, key, in.InputSHA256)
			if replayOnly {
				return requireTaskCommandReceipt(prior, found, err)
			}
			if err != nil || found {
				return prior, err
			}
			out, err := write(tx, actor, expires)
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			body, err := json.Marshal(out)
			if err != nil {
				return storage.TaskQuestionReceipt{}, err
			}
			return out, receipts.Save(ctx, key, storage.Receipt{Fingerprint: in.InputSHA256, Body: body})
		})
}

// PostgreSQL native backups preserve these relations. Cross-engine returns
// must retain their session provenance and receipts before freezing the source.
func requireTaskQuestionReturnSupport(ctx context.Context, tx pgx.Tx, version int) error {
	if version < taskQuestionsSchemaVersion {
		return nil
	}
	var present bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.task_questions)
		OR EXISTS(SELECT 1 FROM mantis.session_instances)
		OR EXISTS(SELECT 1 FROM mantis.command_receipts WHERE kind IN ($1,$2))`,
		storage.AskTaskQuestionCommand, storage.AnswerTaskQuestionCommand).Scan(&present)
	if err != nil {
		return err
	}
	if present {
		return claimFault("CUTOVER_INCOMPLETE", "The destination does not yet support PostgreSQL session instances, task questions and their original receipts.")
	}
	return nil
}
