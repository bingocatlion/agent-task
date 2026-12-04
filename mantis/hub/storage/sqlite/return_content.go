// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

type returnContentWriter struct {
	keyFile, namespace string
	keys               *storage.ContentKeyring
	encodePublication  func(storage.RuntimePlanPublication) (string, error)
	encodeTaskDetail   func(storage.RuntimeTask) ([]byte, error)
}

type returnContentQuery interface {
	catalogQuery
	cutoverReader
}

func (w *returnContentWriter) seal(ctx context.Context, tx *sql.Tx, content storage.ReturnContent) ([]byte, error) {
	defer clear(content.Body)
	if w.keys == nil {
		if err := w.loadTargetKey(ctx, tx); err != nil {
			return nil, err
		}
	}
	return w.keys.Seal(w.namespace, content.Project, content.Binding, content.Body)
}

func (w *returnContentWriter) loadTargetKey(ctx context.Context, tx *sql.Tx) error {
	if w.keyFile == "" {
		return errors.New("set MANTIS_CUTOVER_TARGET_KEY_FILE to the SQLite content keyring for protected return data")
	}
	keys, err := storage.LoadContentKeys(w.keyFile)
	if err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT namespace FROM hub_content_identity WHERE singleton=1`).Scan(&w.namespace); err != nil {
		return err
	}
	id := keys.ActiveID()
	tag, err := keys.VerificationTag(id, w.namespace)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO hub_content_keys(id,verification_tag) VALUES(?,?)`, id, tag); err != nil {
		return err
	}
	w.keys = keys
	return nil
}

// VerifyReturnContent audits migrated encryption tags and envelopes before publication or reuse.
func VerifyReturnContent(ctx context.Context, db returnContentQuery, keyFile, graphDir string) error {
	if err := checkImage(ctx, db); err != nil {
		return err
	}
	content, err := auditCutoverSourceContent(ctx, db, keyFile, graphDir)
	if err != nil {
		return err
	}
	if err := verifyReturnMemoryBodies(ctx, db, content); err != nil {
		return err
	}
	var missing bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM repository_graph_snapshots s
		WHERE NOT EXISTS(SELECT 1 FROM repository_graph_objects o
		WHERE (o.repository_id,o.content_sha256)=(s.repository_id,s.content_sha256) AND o.legacy_cleanup_required=0))`).Scan(&missing); err != nil {
		return err
	}
	if missing {
		return errors.New("a SQLite return graph snapshot is missing its protected object reference")
	}
	rows, err := openCutoverGraphs(ctx, db, content, graphDir)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		graph, err := rows.Graph(ctx)
		clear(graph.Body)
		if err != nil {
			return err
		}
	}
	return rows.Err()
}
