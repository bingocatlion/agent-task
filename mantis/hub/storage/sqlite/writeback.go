// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

const writebackSubmissionRevision = "COALESCE(t.return_submission_revision,t.attempt)"

// ReadPlanSource reads the repository binding in the caller's transaction.
func ReadPlanSource(ctx context.Context, tx *sql.Tx, project, change string) (*storage.TaskPlanSource, error) {
	var selected storage.TaskPlanSource
	var root string
	err := tx.QueryRowContext(ctx, `SELECT b.id,b.remote,b.openspec_root,p.source_sha256
		FROM plans p JOIN repository_bindings b ON b.id=p.repository_id AND b.project=p.project
		WHERE p.project=? AND p.change_key=?`, project, change).
		Scan(&selected.RepositoryID, &selected.Remote, &root, &selected.SourceSHA256)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	selected.Path = repoidentity.ChecklistPath(root, change)
	return &selected, nil
}

// ListPendingWriteback reads approved checklist entries and their source from one snapshot.
func ListPendingWriteback(ctx context.Context, tx *sql.Tx, project, change string) ([]storage.PendingTask, error) {
	source, err := ReadPlanSource(ctx, tx, project, change)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT t.id,t.spec_key,t.fingerprint,q.submission_revision
		FROM tasks t JOIN writeback_outbox q ON q.task_id=t.id AND q.submission_revision=`+writebackSubmissionRevision+`
		WHERE t.project=? AND t.change_key=? AND t.status='done' AND t.source='openspec' AND t.spec_synced=0
		ORDER BY t.position,t.id`, project, change)
	if err != nil {
		return nil, err
	}
	out := []storage.PendingTask{}
	for rows.Next() {
		task := storage.PendingTask{Source: source}
		if err := rows.Scan(&task.TaskID, &task.Key, &task.Fingerprint, &task.SubmissionRevision); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, task)
	}
	return out, rows.Err()
}

// ApplyPendingWriteback updates one approved revision and retires its outbox entry on confirmation.
// A missing or stale approval returns sql.ErrNoRows.
func ApplyPendingWriteback(ctx context.Context, tx *sql.Tx, project, change string, task storage.PendingTask, conflict bool) (bool, error) {
	var synced, recordedConflict bool
	var submission int
	err := tx.QueryRowContext(ctx, `SELECT t.spec_synced,t.spec_sync_conflict,`+writebackSubmissionRevision+` FROM tasks t
		LEFT JOIN writeback_outbox q ON q.task_id=t.id AND q.submission_revision=`+writebackSubmissionRevision+`
		WHERE t.project=? AND t.change_key=? AND t.id=? AND t.spec_key=? AND t.fingerprint=?
		AND t.status='done' AND t.source='openspec' AND (t.spec_synced=1 OR q.task_id IS NOT NULL)
		AND (`+writebackSubmissionRevision+`=? OR (?=0 AND NOT EXISTS
			(SELECT 1 FROM task_notes WHERE task_id=t.id AND kind='review_reject')))`,
		project, change, task.TaskID, task.Key, task.Fingerprint, task.SubmissionRevision, task.SubmissionRevision).
		Scan(&synced, &recordedConflict, &submission)
	if err != nil {
		return false, err
	}
	if synced || (conflict && recordedConflict) {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET spec_synced=?,spec_sync_conflict=? WHERE id=?`,
		!conflict, conflict, task.TaskID); err != nil {
		return false, err
	}
	if !conflict {
		if _, err := tx.ExecContext(ctx, `DELETE FROM writeback_outbox WHERE task_id=? AND submission_revision=?`,
			task.TaskID, submission); err != nil {
			return false, err
		}
	}
	return true, nil
}

// WritebackReceiptFingerprint checks a prior receipt without loading the report body.
func WritebackReceiptFingerprint(ctx context.Context, tx *sql.Tx, project, change, confirmationID string) (string, int, error) {
	var fingerprint string
	var count int
	err := tx.QueryRowContext(ctx, `SELECT fingerprint,task_count FROM writeback_receipts
		WHERE project=? AND change_key=? AND confirmation_id=?`, project, change, confirmationID).Scan(&fingerprint, &count)
	return fingerprint, count, err
}

// InsertWritebackReceipt stores the original report in the acknowledgement transaction.
func InsertWritebackReceipt(ctx context.Context, tx *sql.Tx, in storage.SyncInput, outcome, fingerprint string, report []byte, at int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO writeback_receipts
		(project,change_key,confirmation_id,outcome,fingerprint,file_sha256,request_json,task_count,recorded)
		VALUES(?,?,?,?,?,?,?,?,?)`, in.Project, in.Change, in.ConfirmationID, outcome, fingerprint,
		in.FileSHA256, string(report), len(in.Tasks), at)
	return err
}

// WritebackReceipt holds the original stored report and its confirmation metadata.
type WritebackReceipt struct {
	Report     []byte
	Outcome    string
	RecordedAt time.Time
}

// ReadWritebackReceipt reads the durable report by its project-scoped confirmation key.
func ReadWritebackReceipt(ctx context.Context, db *sql.DB, project, change, confirmationID string) (WritebackReceipt, error) {
	var receipt WritebackReceipt
	var millis int64
	err := db.QueryRowContext(ctx, `SELECT request_json,outcome,recorded FROM writeback_receipts
		WHERE project=? AND change_key=? AND confirmation_id=?`, project, change, confirmationID).
		Scan(&receipt.Report, &receipt.Outcome, &millis)
	if err != nil {
		return WritebackReceipt{}, err
	}
	receipt.RecordedAt = time.UnixMilli(millis).UTC()
	return receipt, nil
}
