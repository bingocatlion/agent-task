// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"

	"mantis.local/mantis/hub/storage"
)

// Returned tasks keep an explicit submission revision. Local legacy tasks use their attempt.
const currentSubmissionRevisionSQL = "COALESCE(t.return_submission_revision,t.attempt)"

// ListPendingReviews selects only the current reviewable submissions after the page anchor.
func ListPendingReviews(ctx context.Context, tx *sql.Tx, project, actor, after string, limit int) ([]storage.PendingTaskReview, error) {
	rows, err := tx.QueryContext(ctx, `SELECT t.id,t.title,`+currentSubmissionRevisionSQL+`
		FROM tasks t WHERE t.project=? AND t.status='review' AND t.submitted_by<>'' AND t.submitted_by<>?
		AND `+currentSubmissionRevisionSQL+`>0 AND t.id>?
		ORDER BY t.id LIMIT ?`, project, actor, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []storage.PendingTaskReview
	for rows.Next() {
		entry := storage.PendingTaskReview{Project: project}
		if err := rows.Scan(&entry.TaskID, &entry.Title, &entry.Revision); err != nil {
			return nil, err
		}
		pending = append(pending, entry)
	}
	return pending, rows.Err()
}

// TaskSubmittedBy reports whether the actor authored the current submission.
func TaskSubmittedBy(ctx context.Context, tx *sql.Tx, task, actor string) (bool, error) {
	var submitted bool
	err := tx.QueryRowContext(ctx, "SELECT COALESCE(submitted_by=?,0) FROM tasks WHERE id=?", actor, task).Scan(&submitted)
	return submitted, err
}

// TaskHasReview reports whether a revision has already been reviewed.
func TaskHasReview(ctx context.Context, tx *sql.Tx, task string) (bool, error) {
	var reviewed bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM task_notes
		WHERE task_id=? AND kind IN ('review_approve','review_reject'))`, task).Scan(&reviewed)
	return reviewed, err
}

// TaskReviewUpdate describes a decision the caller validated in this transaction.
type TaskReviewUpdate struct {
	Project, TaskID, SpecKey, Actor, Note string
	Approved, OpenSpec                    bool
	SubmissionRevision                    int
	At, PreferenceUntil                   int64
}

// ApplyTaskReview persists the decision, activity and writeback intent together.
func ApplyTaskReview(ctx context.Context, tx *sql.Tx, in TaskReviewUpdate) error {
	kind, status := "review_approve", "done"
	if in.Approved {
		if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status='done',spec_synced=0,spec_sync_conflict=0 WHERE id=?`, in.TaskID); err != nil {
			return err
		}
	} else {
		kind, status = "review_reject", "todo"
		if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status='todo',preferred_agent=submitted_by,preferred_until=? WHERE id=?`,
			in.PreferenceUntil, in.TaskID); err != nil {
			return err
		}
	}
	if err := AppendTaskNote(ctx, tx, in.TaskID, in.Actor, kind, in.Note, in.At); err != nil {
		return err
	}
	if !in.Approved {
		if err := recordReopenedPrerequisite(ctx, tx, in); err != nil {
			return err
		}
	}
	if err := AppendProjectEvent(ctx, tx, in.Project, in.TaskID, in.Actor, kind, status, in.At); err != nil {
		return err
	}
	if in.Approved && in.OpenSpec {
		_, err := tx.ExecContext(ctx, `INSERT INTO writeback_outbox(task_id,submission_revision) VALUES(?,?)`,
			in.TaskID, in.SubmissionRevision)
		return err
	}
	return nil
}

func recordReopenedPrerequisite(ctx context.Context, tx *sql.Tx, in TaskReviewUpdate) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO task_notes(task_id,author,kind,body,created)
		SELECT t.id,'system','dependency_reopened',?,? FROM task_deps d JOIN tasks t ON t.id=d.task_id
		WHERE d.prerequisite=? AND d.enabled=1 AND t.status IN ('doing','review')`,
		"Dependency returned for review: "+in.SpecKey, in.At, in.TaskID); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO events(project,task_id,actor,kind,status,created)
		SELECT t.project,t.id,?,'dependency_reopened',t.status,? FROM task_deps d JOIN tasks t ON t.id=d.task_id
		WHERE d.prerequisite=? AND d.enabled=1 AND t.status IN ('doing','review')`,
		in.Actor, in.At, in.TaskID)
	return err
}
