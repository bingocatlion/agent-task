// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

func validWritebackAccess(in storage.TaskWritebackAccess) bool {
	return validProjectKey(in.ProjectKey) && identifier.MatchString(in.Change)
}

func (p *taskStore) PendingWriteback(ctx context.Context, in storage.TaskWritebackAccess) ([]storage.ApprovedTask, error) {
	if !validWritebackAccess(in) {
		return nil, claimFault("VALIDATION", "A valid project and change are required.")
	}
	var pending []storage.ApprovedTask
	err := taskCommand(ctx, p.pool, func(tx pgx.Tx) error {
		if _, _, err := lockReviewActor(ctx, tx, in.ProjectKey, in.Credential, true); err != nil {
			return err
		}
		source, err := loadTaskPlanSource(ctx, tx, in)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT t.id,t.spec_key,t.fingerprint,q.submission_revision FROM mantis.tasks t
			JOIN mantis.writeback_outbox q ON q.tenant_id=t.tenant_id AND q.project_id=t.project_id AND q.task_id=t.id
				AND q.submission_revision=t.submission_revision
			WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.change_key=$3 AND t.status='done' AND t.source='openspec' AND NOT t.spec_synced
			ORDER BY t.position,t.id`, in.Tenant, in.Project, in.Change)
		if err != nil {
			return err
		}
		pending, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.ApprovedTask, error) {
			item := storage.ApprovedTask{Source: source}
			err := row.Scan(&item.TaskID, &item.SpecKey, &item.Fingerprint, &item.Revision)
			return item, err
		})
		return err
	})
	return pending, err
}

func loadTaskPlanSource(ctx context.Context, tx pgx.Tx, in storage.TaskWritebackAccess) (*storage.TaskPlanSource, error) {
	var source storage.TaskPlanSource
	var root string
	err := tx.QueryRow(ctx, `SELECT b.id,b.remote,b.openspec_root,p.source_sha256 FROM mantis.plan_sources p
		JOIN mantis.repository_bindings b ON b.tenant_id=p.tenant_id AND b.project_id=p.project_id AND b.id=p.repository_id
		WHERE p.tenant_id=$1 AND p.project_id=$2 AND p.change_key=$3`, in.Tenant, in.Project, in.Change).
		Scan(&source.RepositoryID, &source.Remote, &root, &source.SourceSHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !repoidentity.OpenSpecRoot(root) {
		return nil, errors.New("stored PostgreSQL plan source has an invalid OpenSpec root")
	}
	source.Path = repoidentity.ChecklistPath(root, in.Change)
	return &source, nil
}

func (p *taskStore) RecordWriteback(ctx context.Context, in storage.TaskWritebackReport) (storage.TaskWritebackReceipt, error) {
	return p.recordWritebackOn(ctx, p.pool, in)
}

func (p *taskStore) recordWritebackOn(ctx context.Context, database transactionStarter, in storage.TaskWritebackReport) (storage.TaskWritebackReceipt, error) {
	if err := storage.ValidateTaskWritebackReport(in); err != nil {
		return storage.TaskWritebackReceipt{}, err
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return storage.TaskWritebackReceipt{}, err
	}
	fingerprint := credentialDigest(string(raw))
	var receipt storage.TaskWritebackReceipt
	err = taskCommand(ctx, database, func(tx pgx.Tx) error {
		owner, now, err := lockReviewActor(ctx, tx, in.ProjectKey, in.Credential, true)
		if err != nil {
			return err
		}
		receipt, err = recordWritebackInTx(ctx, tx, in, owner.id, fingerprint, now)
		return err
	})
	if err == nil {
		return receipt, nil
	}
	if !errors.Is(err, errUnknownTaskCommit) || ctx.Err() != nil {
		return storage.TaskWritebackReceipt{}, keyedCommandError(in.ConfirmationID, err)
	}

	// Revalidate current Owner authority in a new transaction before reading
	// the original receipt. An unknown commit never resubmits the report.
	var found bool
	readErr := taskCommandWithIsolation(ctx, p.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if err := authorizeWritebackReceipt(ctx, tx, in.TaskWritebackAccess); err != nil {
			return err
		}
		var err error
		receipt, found, err = findWritebackCommandReceipt(ctx, commandReceipts{tx: tx, tenant: in.Tenant}, in, fingerprint)
		return err
	})
	if readErr == nil && found {
		return receipt, nil
	}
	var fault *storage.TaskClaimError
	if errors.As(readErr, &fault) {
		switch fault.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return storage.TaskWritebackReceipt{}, readErr
		}
	}
	return storage.TaskWritebackReceipt{}, keyedCommandError(in.ConfirmationID, errUnknownTaskCommit)
}

func requireTaskPlanSource(ctx context.Context, tx pgx.Tx, in storage.TaskWritebackReport) error {
	source, err := loadTaskPlanSource(ctx, tx, in.TaskWritebackAccess)
	if err != nil {
		return err
	}
	if source == nil && (in.RepositoryID != "" || in.Path != "") ||
		source != nil && (in.RepositoryID != source.RepositoryID || in.Path != source.Path) {
		return claimFault("CONFLICT", "The writeback report must match the change's repository and checklist path.")
	}
	for _, item := range in.Tasks {
		if source == nil && item.Source == nil {
			continue
		}
		if source == nil || item.Source == nil || *source != *item.Source {
			return claimFault("CONFLICT", "The checklist source changed after the pending tasks were read.")
		}
	}
	return nil
}

// Confirmations are scoped to a change across authorized Owner credentials.
func recordWritebackInTx(ctx context.Context, tx pgx.Tx, in storage.TaskWritebackReport, owner, fingerprint string, now time.Time) (storage.TaskWritebackReceipt, error) {
	receipts := commandReceipts{tx: tx, tenant: in.Tenant}
	prior, found, err := findWritebackCommandReceipt(ctx, receipts, in, fingerprint)
	if err != nil || found {
		return prior, err
	}
	if err := requireTaskPlanSource(ctx, tx, in); err != nil {
		return storage.TaskWritebackReceipt{}, err
	}
	for _, task := range in.Tasks {
		if err := updateTaskWriteback(ctx, tx, in, task, owner, now); err != nil {
			return storage.TaskWritebackReceipt{}, err
		}
	}
	receipt := storage.TaskWritebackReceipt{Acknowledged: len(in.Tasks), Outcome: in.Outcome, FileSHA256: in.FileSHA256, RecordedAt: now}
	body, err := json.Marshal(storage.TaskWritebackRecord{Receipt: receipt, Report: in})
	if err != nil {
		return storage.TaskWritebackReceipt{}, err
	}
	return receipt, receipts.Save(ctx, in.ReceiptKey(in.ConfirmationID), storage.Receipt{Fingerprint: fingerprint, Body: body})
}

func findWritebackCommandReceipt(ctx context.Context, receipts commandReceipts, in storage.TaskWritebackReport,
	fingerprint string,
) (storage.TaskWritebackReceipt, bool, error) {
	var empty storage.TaskWritebackReceipt
	stored, found, err := receipts.Find(ctx, in.ReceiptKey(in.ConfirmationID))
	if err != nil || !found {
		return empty, found, err
	}
	var prior storage.TaskWritebackRecord
	if err := json.Unmarshal(stored.Body, &prior); err != nil {
		return empty, false, err
	}
	if prior.SQLiteFingerprint {
		raw, err := json.Marshal(in.SyncInput())
		if err != nil {
			return empty, false, err
		}
		fingerprint = storage.SQLiteWritebackFingerprint(in.Outcome, raw)
	}
	if stored.Fingerprint != fingerprint {
		return empty, false, claimFault("CONFLICT", "Confirmation ID was used for a different writeback report.")
	}
	return prior.Receipt, true, nil
}

// Hold the credential and project grant during readback. The append-only
// receipt shares their snapshot and does not need the project's writer lock.
func authorizeWritebackReceipt(ctx context.Context, tx pgx.Tx, in storage.TaskWritebackAccess) error {
	_, expiry, err := lockReviewAuthority(ctx, tx, in.ProjectKey, in.Credential, true)
	if err != nil {
		return err
	}
	var active bool
	if err := tx.QueryRow(ctx, "SELECT $1::timestamptz > clock_timestamp()", expiry).Scan(&active); err != nil {
		return err
	}
	if !active {
		return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return nil
}

func (p *taskStore) ReadWritebackReceipt(ctx context.Context, in storage.TaskWritebackAccess, id string) (storage.TaskWritebackRecord, error) {
	var record storage.TaskWritebackRecord
	if !validWritebackAccess(in) || !identifier.MatchString(id) {
		return record, claimFault("VALIDATION", "A valid project, change and confirmation ID are required.")
	}
	err := taskCommandWithIsolation(ctx, p.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if err := authorizeWritebackReceipt(ctx, tx, in); err != nil {
			return err
		}
		receipts := commandReceipts{tx: tx, tenant: in.Tenant}
		receipt, found, err := receipts.Find(ctx, in.ReceiptKey(id))
		if err != nil {
			return err
		}
		if !found {
			return claimFault("NOT_FOUND", "Writeback confirmation not found for this change.")
		}
		return json.Unmarshal(receipt.Body, &record)
	})
	if err != nil {
		return storage.TaskWritebackRecord{}, err
	}
	return record, nil
}

func updateTaskWriteback(ctx context.Context, tx pgx.Tx, in storage.TaskWritebackReport, item storage.ApprovedTask, owner string, now time.Time) error {
	conflict := in.Outcome == "conflict"
	var synced, recordedConflict bool
	err := tx.QueryRow(ctx, `SELECT t.spec_synced,t.spec_sync_conflict FROM mantis.tasks t
		LEFT JOIN mantis.writeback_outbox q ON q.tenant_id=t.tenant_id AND q.project_id=t.project_id AND q.task_id=t.id
			AND q.submission_revision=t.submission_revision
		WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.change_key=$3 AND t.id=$4 AND t.spec_key=$5
			AND t.fingerprint=$6 AND t.submission_revision=$7 AND t.status='done' AND t.source='openspec'
			AND (t.spec_synced OR q.task_id IS NOT NULL)`,
		in.Tenant, in.Project, in.Change, item.TaskID, item.SpecKey, item.Fingerprint, item.Revision).Scan(&synced, &recordedConflict)
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("CONFLICT", "The writeback report no longer matches an approved submission.")
	}
	if err != nil || synced || (conflict && recordedConflict) {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.tasks SET spec_synced=$4,spec_sync_conflict=$5,version=version+1
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, in.Tenant, in.Project, item.TaskID, !conflict, conflict); err != nil {
		return err
	}
	kind := "spec_sync_conflict"
	if !conflict {
		kind = "spec_synced"
		removed, err := tx.Exec(ctx, `DELETE FROM mantis.writeback_outbox WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND submission_revision=$4`,
			in.Tenant, in.Project, item.TaskID, item.Revision)
		if err != nil {
			return err
		}
		if removed.RowsAffected() != 1 {
			return errors.New("the approved writeback row changed")
		}
	}
	_, err = appendTaskEvent(ctx, tx, in.ProjectKey, item.TaskID, owner, kind, "done", now)
	return err
}
