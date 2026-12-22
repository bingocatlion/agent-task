// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

const taskQuestionsSchemaVersion = 63

func requireTaskQuestionCutoverSupport(ctx context.Context, db cutoverReader, version int) error {
	if version < taskQuestionsSchemaVersion {
		return nil
	}
	var present bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM task_questions)
		OR EXISTS(SELECT 1 FROM command_receipts WHERE kind IN ('ask-task-question','answer-task-question'))`).Scan(&present)
	if err != nil {
		return err
	}
	if present {
		return errors.New("target does not yet support SQLite task questions and their command receipts")
	}
	return nil
}

func ReadQuestionSession(ctx context.Context, tx *sql.Tx, project, author string) (string, error) {
	var session string
	err := tx.QueryRowContext(ctx, `SELECT i.session_id FROM session_instances i
		WHERE i.project=? AND i.agent_id=? AND i.exited_at IS NULL AND i.session_id<>''`,
		project, author).Scan(&session)
	return session, err
}

// taskQuestionRecipientCanAnswer uses effective project grants and an active
// credential that can perform the exact task operation on at least one channel.
const taskQuestionRecipientCanAnswer = `(q.recipient_id='owner' OR EXISTS (
	SELECT 1 FROM agent_credential_access c WHERE c.agent_id=q.recipient_id AND c.project=q.project
	AND c.scope IN ('write','admin') AND c.expires>:now
	AND (c.permission_policy='' OR EXISTS (
		SELECT 1 FROM json_each(NULLIF(c.permission_policy,'')) p
		WHERE json_extract(p.value,'$.resource')='task' AND json_extract(p.value,'$.resource_id')=q.task_id
		AND json_extract(p.value,'$.action')='` + storage.CredentialTaskAnswer + `'
		AND (c.channel='both' OR json_extract(p.value,'$.channel') IN ('both',c.channel))
	))))`

func CanReceiveTaskQuestion(ctx context.Context, tx *sql.Tx, project, task, recipient string, now int64) (bool, error) {
	var allowed bool
	err := tx.QueryRowContext(ctx, `WITH q(project,task_id,recipient_id) AS (VALUES (:project,:task,:recipient))
		SELECT `+taskQuestionRecipientCanAnswer+` FROM q`,
		sql.Named("project", project), sql.Named("task", task), sql.Named("recipient", recipient), sql.Named("now", now)).Scan(&allowed)
	return allowed, err
}
func InsertTaskQuestion(ctx context.Context, tx *sql.Tx, q storage.TaskQuestion) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO task_questions
		(id,project,task_id,attempt,lease_generation,author_id,session_id,recipient_id,body,created_at)
		VALUES(?,?,?,?,?,?,?,?,?,?)`, q.QuestionID, q.Project, q.TaskID, q.Attempt, q.LeaseGeneration,
		q.AuthorID, q.SessionID, q.RecipientID, q.Body, q.CreatedAt.UnixMilli())
	return err
}

// taskQuestionIsLive is evaluated with the same clock and snapshot as the question read.
const taskQuestionIsLive = `t.attempt=q.attempt AND t.lease_generation=q.lease_generation
	AND t.status='doing' AND t.claimed_by=q.author_id AND t.lease_until>:now
	AND EXISTS (SELECT 1 FROM session_instances i
		JOIN agent_credential_access c ON c.agent_id=i.agent_id AND c.project=i.project
		WHERE i.agent_id=q.author_id AND i.project=q.project AND i.session_id=q.session_id
		AND i.exited_at IS NULL AND c.scope IN ('write','admin') AND c.expires>:now)
	AND ` + taskQuestionRecipientCanAnswer

const taskQuestionFrom = ` FROM task_questions q JOIN tasks t ON t.id=q.task_id AND t.project=q.project `
const taskQuestionSummary = `q.id,q.project,q.task_id,q.attempt,q.lease_generation,q.author_id,q.session_id,q.recipient_id,q.created_at`

func ReadTaskQuestionForAnswer(ctx context.Context, tx *sql.Tx, project, task, id, recipient string, now int64) (storage.TaskQuestionReceipt, string, error) {
	q := storage.TaskQuestionReceipt{QuestionID: id}
	q.Project, q.TaskID = project, task
	var state string
	err := tx.QueryRowContext(ctx, `SELECT q.attempt,q.lease_generation,
		CASE WHEN q.answered_at IS NOT NULL THEN 'answered' WHEN `+taskQuestionIsLive+` THEN 'open' ELSE 'stale' END`+
		taskQuestionFrom+`WHERE q.project=:project AND q.task_id=:task AND q.id=:id AND q.recipient_id=:recipient`,
		sql.Named("now", now), sql.Named("project", project), sql.Named("task", task),
		sql.Named("id", id), sql.Named("recipient", recipient)).Scan(&q.Attempt, &q.LeaseGeneration, &state)
	q.Version = questionVersion(state == "answered")
	return q, state, err
}

func AnswerTaskQuestion(ctx context.Context, tx *sql.Tx, id, answer string, now int64) error {
	_, err := tx.ExecContext(ctx, `UPDATE task_questions SET answer=?,answered_at=? WHERE id=?`, answer, now, id)
	return err
}

func ListTaskQuestions(ctx context.Context, tx *sql.Tx, project, task, question, after string, limit int, now int64) ([]storage.TaskQuestion, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+taskQuestionSummary+`,q.body,q.answer,q.answered_at,(`+taskQuestionIsLive+`)`+
		taskQuestionFrom+`WHERE q.project=:project AND q.task_id=:task AND (:question='' OR q.id=:question) AND q.id>:after ORDER BY q.id LIMIT :limit`,
		sql.Named("now", now), sql.Named("project", project), sql.Named("task", task), sql.Named("question", question), sql.Named("after", after), sql.Named("limit", limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []storage.TaskQuestion{}
	for rows.Next() {
		var q storage.TaskQuestion
		var created int64
		var answered sql.NullInt64
		var answer sql.NullString
		var live bool
		if err := rows.Scan(&q.QuestionID, &q.Project, &q.TaskID, &q.Attempt, &q.LeaseGeneration,
			&q.AuthorID, &q.SessionID, &q.RecipientID, &created, &q.Body, &answer, &answered, &live); err != nil {
			return nil, err
		}
		q.CreatedAt, q.Version = time.UnixMilli(created).UTC(), questionVersion(answered.Valid)
		q.State = "stale"
		switch {
		case answered.Valid:
			at := time.UnixMilli(answered.Int64).UTC()
			q.State, q.Answer, q.AnsweredAt = "answered", answer.String, &at
		case live:
			q.State = "open"
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

func ListOpenTaskQuestions(ctx context.Context, tx *sql.Tx, project, recipient, after string, limit int, now int64) ([]storage.TaskQuestionSummary, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+taskQuestionSummary+taskQuestionFrom+`
		WHERE q.project=:project AND q.recipient_id=:recipient AND q.answered_at IS NULL AND q.id>:after
		AND (`+taskQuestionIsLive+`) ORDER BY q.id LIMIT :limit`,
		sql.Named("project", project), sql.Named("recipient", recipient), sql.Named("after", after),
		sql.Named("now", now), sql.Named("limit", limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []storage.TaskQuestionSummary{}
	for rows.Next() {
		var q storage.TaskQuestionSummary
		var created int64
		if err := rows.Scan(&q.QuestionID, &q.Project, &q.TaskID, &q.Attempt, &q.LeaseGeneration,
			&q.AuthorID, &q.SessionID, &q.RecipientID, &created); err != nil {
			return nil, err
		}
		q.CreatedAt, q.Version = time.UnixMilli(created).UTC(), 1
		out = append(out, q)
	}
	return out, rows.Err()
}

func questionVersion(answered bool) int {
	if answered {
		return 2
	}
	return 1
}
