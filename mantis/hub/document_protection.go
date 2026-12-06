// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"crypto/hmac"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type hubContentProtection struct {
	keys                 *storage.ContentKeyring
	namespace            string
	needsDocumentCleanup bool
	needsMemoryCleanup   bool
}

func (s *Store) readContentProtection(ctx context.Context, tx *sql.Tx) (hubContentProtection, error) {
	keys, err := s.contentKeys()
	if err != nil {
		return hubContentProtection{}, err
	}
	row, err := sqlite.ReadContentIdentity(ctx, tx)
	return hubContentProtection{keys: keys, namespace: row.Namespace,
		needsDocumentCleanup: row.DocumentPending, needsMemoryCleanup: row.MemoryPending}, err
}

func (p hubContentProtection) verifyKeys(ctx context.Context, tx *sql.Tx) error {
	tags, err := sqlite.ListContentKeyTags(ctx, tx)
	if err != nil {
		return err
	}
	for _, tag := range tags {
		if err := p.verifyKey(tag.ID, tag.Tag); err != nil {
			return err
		}
	}
	return nil
}

func (p hubContentProtection) verifyKey(id string, stored []byte) error {
	known, err := p.keys.VerificationTag(id, p.namespace)
	if err != nil {
		return err
	}
	if !hmac.Equal(stored, known) {
		return errors.New("the Hub content keyring does not match the database")
	}
	return nil
}

func (p hubContentProtection) recordActiveKey(ctx context.Context, tx *sql.Tx) error {
	id := p.keys.ActiveID()
	tag, err := p.keys.VerificationTag(id, p.namespace)
	if err != nil {
		return err
	}
	stored, err := sqlite.RecordContentKeyTag(ctx, tx, id, tag)
	if err != nil {
		return err
	}
	return p.verifyKey(id, stored)
}

func (p hubContentProtection) sealDocument(ref DocumentRef, content []byte) ([]byte, error) {
	binding, err := storage.SQLiteDocumentBinding(ref)
	if err != nil {
		return nil, err
	}
	return p.keys.Seal(p.namespace, ref.Project, binding, content)
}

func (p hubContentProtection) openDocument(ref DocumentRef, ciphertext []byte, size int) ([]byte, error) {
	binding, err := storage.SQLiteDocumentBinding(ref)
	if err != nil {
		return nil, err
	}
	content, err := p.keys.Open(p.namespace, ref.Project, binding, ciphertext)
	if err != nil {
		return nil, err
	}
	if len(content) != size {
		return nil, errors.New("document content size does not match its metadata")
	}
	return content, nil
}

var errContentProtectionPending = errors.New("the Hub requires content encryption migration before serving")

func (s *Store) contentProtectionReady(ctx context.Context) error {
	_, err := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (struct{}, error) {
		p, err := s.readContentProtection(ctx, tx)
		if err != nil {
			return struct{}{}, err
		}
		if p.needsDocumentCleanup || p.needsMemoryCleanup {
			return struct{}{}, errContentProtectionPending
		}
		return struct{}{}, p.verifyKeys(ctx, tx)
	})
	return err
}

func (s *Store) migrateContentProtection(ctx context.Context) error {
	if err := s.contentProtectionReady(ctx); !errors.Is(err, errContentProtectionPending) {
		return err
	}
	type protectionProgress struct {
		documentPending, memoryPending bool
		rewritten                      int
	}
	for {
		result, err := inTx(ctx, s.db, func(tx *sql.Tx) (protectionProgress, error) {
			p, err := s.readContentProtection(ctx, tx)
			if err != nil {
				return protectionProgress{}, err
			}
			if err := p.verifyKeys(ctx, tx); err != nil {
				return protectionProgress{}, err
			}
			progress := protectionProgress{documentPending: p.needsDocumentCleanup, memoryPending: p.needsMemoryCleanup}
			if progress.documentPending {
				progress.rewritten, err = p.migrateDocumentBatch(ctx, tx)
				if err == nil && progress.rewritten == 0 {
					progress.rewritten, err = p.migratePlanContent(ctx, tx)
				}
			}
			if err == nil && progress.rewritten == 0 && progress.memoryPending {
				progress.rewritten, err = p.migrateMemoryBatch(ctx, tx)
			}
			return progress, err
		})
		if err != nil {
			return err
		}
		if !result.documentPending && !result.memoryPending {
			return nil
		}
		if result.rewritten == 0 {
			return sqlite.FinishContentProtection(ctx, s.db)
		}
	}
}

func (p hubContentProtection) migrateDocumentBatch(ctx context.Context, tx *sql.Tx) (int, error) {
	const batchSize = 16
	pending, err := sqlite.ListLegacyDocuments(ctx, tx, batchSize)
	if err != nil || len(pending) == 0 {
		return 0, err
	}
	if err := p.recordActiveKey(ctx, tx); err != nil {
		return 0, err
	}
	for _, old := range pending {
		ciphertext, err := p.sealDocument(old.Ref, old.Content)
		if err != nil {
			return 0, err
		}
		if err := sqlite.ProtectDocument(ctx, tx, old.RowID, ciphertext, len(old.Content)); err != nil {
			return 0, err
		}
	}
	return len(pending), nil
}
