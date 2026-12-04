// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"crypto/hmac"
	"errors"
	"io"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

type cutoverContent struct {
	keys      *storage.ContentKeyring
	namespace string
}

func auditCutoverSourceContent(ctx context.Context, db returnContentQuery, keyFile, graphDir string) (cutoverContent, error) {
	var content cutoverContent
	var documentsPending, memoryPending bool
	err := db.QueryRowContext(ctx, `SELECT namespace,document_cleanup_required,memory_cleanup_required
		FROM hub_content_identity WHERE singleton=1`).Scan(&content.namespace, &documentsPending, &memoryPending)
	if err != nil {
		return content, err
	}
	if documentsPending || memoryPending {
		return content, errors.New("finish SQLite content protection and cleanup before freezing the source")
	}
	ledger, err := content.verifyLedger(ctx, db, keyFile)
	if err != nil {
		return content, err
	}
	if err := verifyCutoverSourceHeaders(ctx, db, ledger); err != nil {
		return content, err
	}
	return content, verifyCutoverSourceGraphHeaders(ctx, db, graphblob.Local{Directory: graphDir}, ledger)
}

func (c *cutoverContent) verifyLedger(ctx context.Context, db returnContentQuery, keyFile string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,verification_tag FROM hub_content_keys`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	ledger := make(map[string]bool)
	for rows.Next() {
		var id string
		var tag []byte
		if err := rows.Scan(&id, &tag); err != nil {
			return nil, err
		}
		if c.keys == nil {
			c.keys, err = storage.LoadContentKeys(keyFile)
			if err != nil {
				return nil, err
			}
		}
		known, err := c.keys.VerificationTag(id, c.namespace)
		if err != nil || !hmac.Equal(known, tag) {
			return nil, errors.New("the source content keyring does not match the frozen SQLite image")
		}
		ledger[id] = true
	}
	return ledger, rows.Err()
}

func verifyCutoverSourceHeaders(ctx context.Context, db returnContentQuery, ledger map[string]bool) error {
	var version int
	if err := db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	query := `SELECT substr(CAST(content AS BLOB),1,?1) FROM documents
		UNION ALL SELECT substr(CAST(payload AS BLOB),1,?1) FROM bundle_imports
		UNION ALL SELECT substr(CAST(content AS BLOB),1,?1) FROM bundle_stage_files
		UNION ALL SELECT substr(CAST(body AS BLOB),1,?1) FROM memories
		UNION ALL SELECT substr(CAST(incoming_body AS BLOB),1,?1) FROM memory_file_sync_conflicts`
	if version >= protectedPlanConflictsVersion {
		query += ` UNION ALL SELECT substr(message_ciphertext,1,?1) FROM bundle_import_conflicts WHERE message_ciphertext IS NOT NULL`
	}
	rows, err := db.QueryContext(ctx, query, storage.ContentEnvelopeHeaderLimit)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var header []byte
		if err := rows.Scan(&header); err != nil {
			return err
		}
		if err := verifyCutoverSourceHeader(ledger, header); err != nil {
			return err
		}
	}
	return rows.Err()
}

func verifyCutoverSourceGraphHeaders(ctx context.Context, db returnContentQuery, blobs graphblob.Local, ledger map[string]bool) error {
	rows, err := db.QueryContext(ctx, `SELECT o.repository_id,o.object_sha256 FROM repository_graph_objects o
		WHERE EXISTS(SELECT 1 FROM repository_graph_snapshots s WHERE s.repository_id=o.repository_id AND s.content_sha256=o.content_sha256)`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var repository, digest string
		if err := rows.Scan(&repository, &digest); err != nil {
			return err
		}
		file, err := blobs.Open(ctx, repository, digest)
		if err != nil {
			return err
		}
		header, err := io.ReadAll(io.LimitReader(file, int64(storage.ContentEnvelopeHeaderLimit)))
		if err := errors.Join(err, file.Close()); err != nil {
			return err
		}
		if err := verifyCutoverSourceHeader(ledger, header); err != nil {
			return err
		}
	}
	return rows.Err()
}

func verifyCutoverSourceHeader(ledger map[string]bool, header []byte) error {
	id, err := storage.ContentEnvelopeKeyID(header)
	if err != nil || !ledger[id] {
		return errors.New("the source content key ledger does not cover a frozen SQLite envelope")
	}
	return nil
}
