package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// Acknowledge records the workspace confirmation after a matching approval.
func (s *Store) Acknowledge(ctx context.Context, actor Actor, in SyncInput) (int, error) {
	return s.updateWriteback(ctx, actor, in, false)
}

// RecordWritebackConflict records a mismatch while leaving the approval and pending writeback intact.
func (s *Store) RecordWritebackConflict(ctx context.Context, actor Actor, in SyncInput) (int, error) {
	return s.updateWriteback(ctx, actor, in, true)
}

func (s *Store) updateWriteback(ctx context.Context, actor Actor, in SyncInput, conflict bool) (int, error) {
	if err := ownerOnly(actor); err != nil {
		return 0, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return 0, err
	}
	if !validID(in.Change) || len(in.Tasks) > 2000 {
		return 0, fault("VALIDATION", "Invalid writeback acknowledgement.")
	}
	outcome := "confirmed"
	if conflict {
		outcome = "conflict"
	}
	fingerprint, err := writebackFingerprint(in, outcome)
	if err != nil {
		return 0, err
	}
	count, err := commandTx(ctx, s.db, in.ConfirmationID, func(tx *sql.Tx) (int, error) {
		if in.ConfirmationID != "" {
			count, found, err := writebackReceipt(ctx, tx, in, fingerprint)
			if err != nil || found {
				return count, err
			}
		}
		if err := requireWritebackSource(ctx, tx, in); err != nil {
			return 0, err
		}

		kind := "spec_synced"
		if conflict {
			kind = "spec_sync_conflict"
		}
		for _, task := range in.Tasks {
			changed, err := sqlite.ApplyPendingWriteback(ctx, tx, in.Project, in.Change, task, conflict)
			if errors.Is(err, sql.ErrNoRows) {
				return 0, fault("CONFLICT", "The writeback report no longer matches an approved submission.")
			}
			if err != nil {
				return 0, err
			}
			if !changed {
				continue
			}
			if err := event(ctx, tx, in.Project, task.TaskID, actor.ID, kind, "done", s.now().UnixMilli()); err != nil {
				return 0, err
			}
		}
		if in.ConfirmationID != "" {
			report, err := json.Marshal(in)
			if err != nil {
				return 0, err
			}
			err = sqlite.InsertWritebackReceipt(ctx, tx, in, outcome, fingerprint, report, s.now().UnixMilli())
			if err != nil {
				return 0, err
			}
		}
		return len(in.Tasks), nil
	})
	if err == nil || ctx.Err() != nil || PublicFault(err).Code != "COMMIT_UNKNOWN" {
		return count, err
	}

	// An acknowledged file may have been changed again since this transaction.
	// Reconcile through the original receipt in a fresh authorized snapshot.
	type savedWriteback struct {
		count int
		found bool
	}
	saved, readErr := authorizedRead(ctx, s, actor, func(tx *sql.Tx) (savedWriteback, error) {
		count, found, err := writebackReceipt(ctx, tx, in, fingerprint)
		return savedWriteback{count: count, found: found}, err
	})
	if readErr == nil && saved.found {
		return saved.count, nil
	}
	if readErr != nil {
		switch PublicFault(readErr).Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return 0, readErr
		}
	}
	return 0, err
}

// writebackFingerprint validates the new file attestation. Older workspace
// clients retain their existing versioned acknowledgement and replay behavior.
func writebackFingerprint(in SyncInput, outcome string) (string, error) {
	if in.ConfirmationID == "" && in.FileSHA256 == "" && len(in.Mismatches) == 0 {
		return "", nil
	}
	if !validID(in.ConfirmationID) || !validFingerprint(in.FileSHA256) || len(in.Tasks) == 0 {
		return "", fault("VALIDATION", "A confirmation ID, file SHA-256 and approved tasks are required.")
	}
	seen := make(map[string]bool, len(in.Tasks))
	for _, task := range in.Tasks {
		if !validID(task.TaskID) || !validID(task.Key) || !validFingerprint(task.Fingerprint) ||
			task.SubmissionRevision <= 0 || seen[task.TaskID] {
			return "", fault("VALIDATION", "Confirm each approved task and its submission revision once.")
		}
		seen[task.TaskID] = true
	}
	for _, mismatch := range in.Mismatches {
		if outcome != "conflict" || !seen[mismatch.TaskID] {
			return "", fault("VALIDATION", "Report conflicts only for tasks in this acknowledgement.")
		}
		delete(seen, mismatch.TaskID)
		switch mismatch.Reason {
		case "missing":
			if mismatch.Line != 0 || mismatch.ObservedFingerprint != "" {
				return "", fault("VALIDATION", "A missing checklist item has no observed line or fingerprint.")
			}
		case "edited":
			if mismatch.Line <= 0 || !validFingerprint(mismatch.ObservedFingerprint) {
				return "", fault("VALIDATION", "Report the observed line and fingerprint of an edited item.")
			}
		default:
			return "", fault("VALIDATION", "Unknown writeback conflict reason.")
		}
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	return storage.SQLiteWritebackFingerprint(outcome, payload), nil
}

// WritebackRecord is the original report, including the observed coordinates
// of any rejected checklist entries.
type WritebackRecord struct {
	SyncInput
	Outcome    string    `json:"outcome"`
	RecordedAt time.Time `json:"recorded_at"`
}

// GetWritebackReceipt reads the durable confirmation or conflict by its key.
func (s *Store) GetWritebackReceipt(ctx context.Context, actor Actor, project, change, confirmationID string) (WritebackRecord, error) {
	if err := ownerOnly(actor); err != nil {
		return WritebackRecord{}, err
	}
	if err := projectAccess(actor, project); err != nil {
		return WritebackRecord{}, err
	}
	if !validID(change) || !validID(confirmationID) {
		return WritebackRecord{}, fault("VALIDATION", "Supply a change and confirmation ID.")
	}
	receipt, err := sqlite.ReadWritebackReceipt(ctx, s.db, project, change, confirmationID)
	if errors.Is(err, sql.ErrNoRows) {
		return WritebackRecord{}, fault("NOT_FOUND", "Checklist receipt not found.")
	}
	if err != nil {
		return WritebackRecord{}, err
	}
	out := WritebackRecord{Outcome: receipt.Outcome, RecordedAt: receipt.RecordedAt}
	err = json.Unmarshal(receipt.Report, &out.SyncInput)
	return out, err
}

// writebackReceipt reconciles a completed request without changing current task state.
func writebackReceipt(ctx context.Context, tx *sql.Tx, in SyncInput, fingerprint string) (int, bool, error) {
	previous, count, err := sqlite.WritebackReceiptFingerprint(ctx, tx, in.Project, in.Change, in.ConfirmationID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if previous != fingerprint {
		return 0, false, fault("CONFLICT", "Confirmation ID was used for a different file or approval report.")
	}
	return count, true, nil
}
