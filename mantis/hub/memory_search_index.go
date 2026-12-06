// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type MemorySearchRebuild = storage.MemorySearchRebuild

type MemorySearchIndexReport = storage.MemorySearchIndexReport

func (s *Store) RebuildMemorySearch(ctx context.Context, actor Actor, in MemorySearchRebuild) (MemorySearchIndexReport, error) {
	if err := ownerOnly(actor); err != nil {
		return MemorySearchIndexReport{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemorySearchIndexReport{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return MemorySearchIndexReport{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (MemorySearchIndexReport, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, in.Project); err != nil {
			return MemorySearchIndexReport{}, err
		}
		return in.Record(ctx, receipts, func() (MemorySearchIndexReport, error) {
			p, err := s.readContentProtection(ctx, tx)
			if err != nil {
				return MemorySearchIndexReport{}, err
			}
			out, err := sqlite.RebuildMemorySearch(ctx, tx, in.Project, p.openMemoryBody)
			if err == nil && in.RequestID != "" {
				err = event(ctx, tx, in.Project, "", actor.ID, storage.MemorySearchRebuiltEvent, "", s.now().UnixMilli())
			}
			return out, err
		})
	})
}
