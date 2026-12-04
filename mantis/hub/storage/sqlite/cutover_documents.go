// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

type cutoverDocuments struct {
	*sql.Rows
	keys      *storage.ContentKeyring
	namespace string
}

func openCutoverDocuments(ctx context.Context, db *sql.DB, content cutoverContent) (storage.CutoverDocuments, error) {
	rows, err := db.QueryContext(ctx, `SELECT project,change_key,task_id,name,version,media_type,author,created,content_size,content
		FROM documents ORDER BY project,change_key,task_id,name,version`)
	if err != nil {
		return nil, err
	}
	return &cutoverDocuments{Rows: rows, keys: content.keys, namespace: content.namespace}, nil
}

func (r *cutoverDocuments) Document() (storage.Document, error) {
	var document storage.Document
	var created int64
	var sealed []byte
	err := r.Scan(&document.Project, &document.Change, &document.TaskID, &document.Name, &document.Version,
		&document.MediaType, &document.Author, &created, &document.Size, &sealed)
	if err != nil {
		return document, err
	}
	if document.Size < 0 {
		return document, errors.New("protect the legacy SQLite document before freezing the source")
	}
	binding, err := storage.SQLiteDocumentBinding(document.DocumentRef)
	if err != nil {
		return document, err
	}
	body, err := r.keys.Open(r.namespace, document.Project, binding, sealed)
	if err != nil {
		return document, errors.New("a frozen SQLite document failed content authentication")
	}
	if len(body) != document.Size {
		clear(body)
		return document, errors.New("a frozen SQLite document does not match its recorded size")
	}
	document.Created, document.Content = time.UnixMilli(created).UTC(), body
	return document, nil
}
