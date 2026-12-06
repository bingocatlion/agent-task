// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type MemoryFileRetentionInput = storage.MemoryFileRetentionInput
type MemoryFileRetentionReport = storage.MemoryFileRetentionReport

func normalizeMemoryFileRetention(in *MemoryFileRetentionInput) error {
	if in.FileKeepVersions == 0 {
		in.FileKeepVersions = 50
	}
	if in.FileMaxAgeHours == 0 {
		in.FileMaxAgeHours = 180 * 24
	}
	if in.Limit == 0 {
		in.Limit = 100
	}
	if in.FileKeepVersions < 1 || in.FileMaxAgeHours < 1 || in.FileMaxAgeHours > 24*365*100 || in.Limit < 1 || in.Limit > 1000 {
		return fault("VALIDATION", "Provide positive retention settings and a batch limit from 1 through 1000.")
	}
	return nil
}

func authorizeMemoryFileRetention(actor Actor, in *MemoryFileRetentionInput) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return err
	}
	return normalizeMemoryFileRetention(in)
}

// RetainMemoryFiles previews a fresh batch or executes an idempotent cleanup.
func (s *Store) RetainMemoryFiles(ctx context.Context, actor Actor, in MemoryFileRetentionInput) (MemoryFileRetentionReport, error) {
	if err := authorizeMemoryFileRetention(actor, &in); err != nil {
		return MemoryFileRetentionReport{}, err
	}
	run := func(tx *sql.Tx, receipts storage.ReceiptWriter) (MemoryFileRetentionReport, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return MemoryFileRetentionReport{}, err
		}
		return in.Record(ctx, receipts, func() (MemoryFileRetentionReport, error) {
			out := MemoryFileRetentionReport{Project: in.Project, Applied: in.Apply}
			now := s.now()
			cutoff := now.Add(-time.Duration(in.FileMaxAgeHours) * time.Hour)
			versions, err := sqlite.ListExpiredMemoryFileVersions(ctx, tx, in, cutoff.UnixMilli())
			if err != nil {
				return out, err
			}
			out.FileVersions = len(versions)
			if !in.Apply || len(versions) == 0 {
				return out, nil
			}
			if err := sqlite.DeleteMemoryFileVersions(ctx, tx, in.Project, versions); err != nil {
				return out, err
			}
			return out, event(ctx, tx, in.Project, "", actor.ID, "knowledge_retention_applied", "", now.UnixMilli())
		})
	}
	if !in.Apply {
		return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (MemoryFileRetentionReport, error) {
			return run(tx, sqlite.Receipts(tx))
		})
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, run)
}

func (s *PostgresRuntime) memoryFileRetention() storage.RuntimeMemoryFileRetention {
	backend, _ := s.schema.(storage.RuntimeMemoryFileRetention)
	return backend
}

func (s *PostgresRuntime) retainMemoryFiles(ctx context.Context, actor Actor, in MemoryFileRetentionInput) (MemoryFileRetentionReport, error) {
	if err := authorizeMemoryFileRetention(actor, &in); err != nil {
		return MemoryFileRetentionReport{}, err
	}
	return s.memoryFileRetention().RetainRuntimeMemoryFiles(ctx, s.projectKey(in.Project), actor.runtimeCredential, in)
}

func (s *PostgresRuntime) pinMemoryFile(ctx context.Context, actor Actor, in MemoryFilePinInput) (MemoryFilePinInput, error) {
	if _, err := validateMemoryFilePin(actor, in); err != nil {
		return MemoryFilePinInput{}, err
	}
	return s.memoryFileRetention().PinRuntimeMemoryFileWithReceipt(ctx, s.projectKey(in.Project), actor.runtimeCredential, in)
}
