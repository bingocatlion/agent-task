// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func (p hubContentProtection) sealPlanContent(project, kind, id, path string, body []byte) ([]byte, error) {
	binding, err := storage.SQLitePlanContentBinding(kind, id, path)
	if err != nil {
		return nil, err
	}
	return p.keys.Seal(p.namespace, project, binding, body)
}

func (p hubContentProtection) openPlanContent(project, kind, id, path string, ciphertext []byte) ([]byte, error) {
	binding, err := storage.SQLitePlanContentBinding(kind, id, path)
	if err != nil {
		return nil, err
	}
	return p.keys.Open(p.namespace, project, binding, ciphertext)
}

func (s *Store) planContentWriter(ctx context.Context, tx *sql.Tx) (hubContentProtection, error) {
	p, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return p, err
	}
	if p.needsDocumentCleanup {
		return p, errors.New("the Hub requires document encryption migration before accepting writes")
	}
	return p, p.recordActiveKey(ctx, tx)
}

// Rewrite one import payload at a time because a staged bundle can be large.
// Each row and its metadata conversion commit together.
func (p hubContentProtection) migratePlanContent(ctx context.Context, tx *sql.Tx) (int, error) {
	preview, err := sqlite.ReadLegacyPlanPreview(ctx, tx)
	if err == nil {
		var links struct {
			RepositoryID string `json:"repository_id"`
			SourceCommit string `json:"source_commit"`
		}
		if err := json.Unmarshal(preview.Body, &links); err != nil {
			return 0, errors.New("invalid legacy OpenSpec import payload")
		}
		if err := p.recordActiveKey(ctx, tx); err != nil {
			return 0, err
		}
		ciphertext, err := p.sealPlanContent(preview.Project, "preview", preview.ID, preview.Path, preview.Body)
		if err != nil {
			return 0, err
		}
		return 1, sqlite.ProtectLegacyPlanPreview(ctx, tx, preview.ID, links.RepositoryID, links.SourceCommit, ciphertext)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	file, err := sqlite.ReadLegacyStageFile(ctx, tx)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if err := p.recordActiveKey(ctx, tx); err != nil {
		return 0, err
	}
	ciphertext, err := p.sealPlanContent(file.Project, "stage", file.ID, file.Path, file.Body)
	if err != nil {
		return 0, err
	}
	return 1, sqlite.ProtectLegacyStageFile(ctx, tx, file.ID, file.Path, ciphertext)
}
