// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type MemorySearchRebuild struct {
	Project string `json:"project"`
}

type MemorySearchIndexReport = storage.MemorySearchIndexReport

func (s *Store) RebuildMemorySearch(ctx context.Context, actor Actor, in MemorySearchRebuild) (MemorySearchIndexReport, error) {
	if err := ownerOnly(actor); err != nil {
		return MemorySearchIndexReport{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemorySearchIndexReport{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (MemorySearchIndexReport, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, in.Project); err != nil {
			return MemorySearchIndexReport{}, err
		}
		p, err := s.readContentProtection(ctx, tx)
		if err != nil {
			return MemorySearchIndexReport{}, err
		}
		return sqlite.RebuildMemorySearch(ctx, tx, in.Project, p.openMemoryBody)
	})
}
