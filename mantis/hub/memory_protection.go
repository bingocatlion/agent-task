// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func (m Memory) ref() MemoryRef {
	return MemoryRef{Project: m.Project, Scope: m.Scope, TaskID: m.TaskID, Owner: m.Owner, Key: m.Key, Version: m.Version}
}

func memoryBodyBinding(ref MemoryRef) ([]byte, error) {
	return storage.SQLiteMemoryBodyBinding(ref)
}

func (p hubContentProtection) sealMemoryBody(ref MemoryRef, body string) ([]byte, error) {
	binding, err := memoryBodyBinding(ref)
	if err != nil {
		return nil, err
	}
	return p.keys.Seal(p.namespace, ref.Project, binding, []byte(body))
}

func (p hubContentProtection) openMemoryBody(ref MemoryRef, ciphertext []byte, size int) (string, error) {
	binding, err := memoryBodyBinding(ref)
	if err != nil {
		return "", err
	}
	body, err := p.keys.Open(p.namespace, ref.Project, binding, ciphertext)
	if err != nil {
		return "", err
	}
	if len(body) != size {
		return "", errors.New("memory content size does not match its metadata")
	}
	return string(body), nil
}

func (c MemoryFileConflict) incomingBinding() ([]byte, error) {
	return storage.SQLiteMemoryConflictBinding(c.ConflictID, c.Machine, c.LogicalPath, c.BaseVersion, c.ObservedVersion, c.IncomingDigest)
}

func (p hubContentProtection) sealMemoryCandidate(c MemoryFileConflict) ([]byte, error) {
	binding, err := c.incomingBinding()
	if err != nil {
		return nil, err
	}
	return p.keys.Seal(p.namespace, c.Project, binding, []byte(c.Incoming))
}

func (p hubContentProtection) openMemoryCandidate(c MemoryFileConflict, ciphertext []byte) (string, error) {
	binding, err := c.incomingBinding()
	if err != nil {
		return "", err
	}
	body, err := p.keys.Open(p.namespace, c.Project, binding, ciphertext)
	if err != nil {
		return "", err
	}
	if hash(string(body)) != c.IncomingDigest {
		return "", errors.New("memory candidate content does not match its digest")
	}
	return string(body), nil
}

func (s *Store) memoryContentWriter(ctx context.Context, tx *sql.Tx) (hubContentProtection, error) {
	p, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return p, err
	}
	if p.needsMemoryCleanup {
		return p, errors.New("the Hub requires memory encryption migration before accepting writes")
	}
	return p, p.recordActiveKey(ctx, tx)
}

func (p hubContentProtection) migrateMemoryBatch(ctx context.Context, tx *sql.Tx) (int, error) {
	const batchSize = 32
	pending, err := sqlite.ListLegacyMemoryRevisions(ctx, tx, batchSize)
	if err != nil {
		return 0, err
	}
	if len(pending) == 0 {
		return p.migrateMemoryCandidate(ctx, tx)
	}
	if err := p.recordActiveKey(ctx, tx); err != nil {
		return 0, err
	}
	for _, item := range pending {
		ciphertext, err := p.sealMemoryBody(item.Ref, item.Body)
		if err != nil {
			return 0, err
		}
		if err := sqlite.ProtectMemoryRevision(ctx, tx, item.RowID, ciphertext, len(item.Body)); err != nil {
			return 0, err
		}
	}
	return len(pending), nil
}

func (p hubContentProtection) migrateMemoryCandidate(ctx context.Context, tx *sql.Tx) (int, error) {
	row, err := sqlite.ReadLegacyMemoryFileConflict(ctx, tx)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if err := p.recordActiveKey(ctx, tx); err != nil {
		return 0, err
	}
	ciphertext, err := p.sealMemoryCandidate(runtimeMemoryFileConflict(row))
	if err != nil {
		return 0, err
	}
	err = sqlite.ProtectMemoryFileCandidate(ctx, tx, row.Project, row.ID, ciphertext)
	return 1, err
}
