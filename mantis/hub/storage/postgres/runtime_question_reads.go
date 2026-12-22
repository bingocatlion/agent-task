// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ListRuntimeTaskQuestions(ctx context.Context, in storage.RuntimeTaskQuestionQuery) ([]storage.TaskQuestion, error) {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return nil, err
	}
	if err := validateQuestionPage(in); err != nil {
		return nil, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	items := []storage.TaskQuestion{}
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		now, _, err := readQuestionAuthority(ctx, tx, in)
		if err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.tasks t WHERE `+taskPointPredicate+`)`,
			in.Tenant, in.Project, in.TaskID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return claimFault("NOT_FOUND", "Task not found.")
		}
		rows, err := tx.Query(ctx, `SELECT `+taskQuestionSummary+`,q.body,COALESCE(q.answer,''),q.answered_at,
			CASE WHEN q.answered_at IS NOT NULL THEN 'answered' WHEN `+taskQuestionIsLive+` THEN 'open' ELSE 'stale' END`+
			taskQuestionFrom+`
			WHERE (q.tenant_id,q.project_id,q.task_id)=($1,$2,$4) AND ($5='' OR q.id=$5) AND q.id COLLATE "C" > $6
			ORDER BY q.id COLLATE "C" LIMIT $7`, in.Tenant, in.Project, now, in.TaskID, in.QuestionID, in.After, in.Limit)
		if err != nil {
			return err
		}
		items, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.TaskQuestion, error) {
			var q storage.TaskQuestion
			err := row.Scan(append(questionSummaryTargets(&q.TaskQuestionSummary), &q.Body, &q.Answer, &q.AnsweredAt, &q.State)...)
			q.CreatedAt = q.CreatedAt.UTC()
			if q.AnsweredAt != nil {
				at := q.AnsweredAt.UTC()
				q.AnsweredAt = &at
				q.Version = 2
			}
			return q, err
		})
		if err == nil && in.QuestionID != "" && len(items) == 0 {
			return claimFault("NOT_FOUND", "The question was not found on this task.")
		}
		return err
	})
	return items, err
}

func (s *Schema) ListRuntimeOpenTaskQuestions(ctx context.Context, in storage.RuntimeTaskQuestionQuery) ([]storage.TaskQuestionSummary, error) {
	if err := validateQuestionPage(in); err != nil {
		return nil, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	items := []storage.TaskQuestionSummary{}
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		now, actor, err := readQuestionAuthority(ctx, tx, in)
		if err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.projects WHERE (tenant_id,id)=($1,$2))`,
			in.Tenant, in.Project).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return claimFault("NOT_FOUND", "Project not found.")
		}
		if !actor.Owner && (actor.Scope == "read" || actor.Reviewer) {
			return nil
		}
		rows, err := tx.Query(ctx, `SELECT `+taskQuestionSummary+taskQuestionFrom+`
			WHERE (q.tenant_id,q.project_id,q.recipient_id)=($1,$2,$4) AND q.answered_at IS NULL AND q.id COLLATE "C" > $5
			AND (`+taskQuestionIsLive+`) ORDER BY q.id COLLATE "C" LIMIT $6`,
			in.Tenant, in.Project, now, questionRecipient(actor), in.After, in.Limit)
		if err != nil {
			return err
		}
		items, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.TaskQuestionSummary, error) {
			var q storage.TaskQuestionSummary
			err := row.Scan(questionSummaryTargets(&q)...)
			q.CreatedAt = q.CreatedAt.UTC()
			return q, err
		})
		return err
	})
	return items, err
}

func validateQuestionPage(in storage.RuntimeTaskQuestionQuery) error {
	if !identifier.MatchString(in.Tenant) || !identifier.MatchString(in.Project) || in.Credential == "" ||
		in.Limit < 1 || in.Limit > 51 || (in.After != "" && !identifier.MatchString(in.After)) ||
		(in.QuestionID != "" && (!identifier.MatchString(in.QuestionID) || in.After != "")) {
		return claimFault("VALIDATION", "Supply an authorized project and valid question page.")
	}
	return nil
}

func readQuestionAuthority(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskQuestionQuery) (time.Time, storage.RuntimeActor, error) {
	actor, expires, err := projectSnapshotActor(ctx, tx, in.ProjectKey, in.Credential)
	if err != nil {
		return time.Time{}, actor, err
	}
	var now time.Time
	err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	if err == nil && !expires.After(now) {
		err = claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return now, actor, err
}

func questionSummaryTargets(q *storage.TaskQuestionSummary) []any {
	q.Version = 1
	return []any{&q.QuestionID, &q.Project, &q.TaskID, &q.Attempt, &q.LeaseGeneration, &q.AuthorID, &q.SessionID, &q.RecipientID, &q.CreatedAt}
}
