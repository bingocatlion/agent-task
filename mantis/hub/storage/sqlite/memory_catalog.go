// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

// VisitMemoryCatalog walks visible revisions and at most one lookahead item.
func VisitMemoryCatalog(ctx context.Context, tx *sql.Tx, project string, actor storage.RuntimeActor, filter storage.MemoryCatalogFilter,
	open MemoryBodyReader, visit func(storage.RuntimeMemoryRecord) (bool, error)) error {
	var updatedAfter int64
	if filter.UpdatedAfter != nil {
		updatedAfter = filter.UpdatedAfter.UnixMilli()
	}
	var after storage.MemoryCatalogAnchor
	if filter.After != nil {
		after = *filter.After
	}
	rows, err := tx.QueryContext(ctx, `SELECT m.task_id,m.scope,m.owner,m.key,m.version,m.author,m.created,
		m.body_size,m.body FROM memories m`+MemoryJoinTombstone+`
		WHERE m.project=? AND (?='' OR m.scope=?) AND (?='' OR m.task_id=?)
		AND (?='' OR substr(m.key,1,length(?))=?)
		AND (m.scope!='file' OR ?) AND (m.scope!='agent' OR ? OR m.owner=?)
		AND (? OR m.created>?) AND `+MemoryVisibleVersion+` AND `+MemoryCurrentVersion+`
		AND (NOT ? OR m.created<? OR (m.created=? AND (m.task_id,m.scope,m.owner,m.key)>(?,?,?,?)))
		ORDER BY m.created DESC,m.task_id,m.scope,m.owner,m.key LIMIT ?`,
		project, filter.Scope, filter.Scope, filter.TaskID, filter.TaskID, filter.KeyPrefix, filter.KeyPrefix, filter.KeyPrefix,
		filter.IncludeFiles, actor.Owner, actor.ID, filter.UpdatedAfter == nil, updatedAfter, filter.After != nil,
		after.Time, after.Time, after.Task, after.Scope, after.Owner, after.Key, filter.Limit+1)
	if err != nil {
		return err
	}
	for rows.Next() {
		item := storage.RuntimeMemoryRecord{MemoryRef: storage.MemoryRef{Project: project}}
		var at int64
		var size int
		var ciphertext []byte
		if err := rows.Scan(&item.TaskID, &item.Scope, &item.Owner, &item.Key, &item.Version, &item.Author, &at, &size, &ciphertext); err != nil {
			return errors.Join(err, rows.Close())
		}
		item.Body, err = open(item.MemoryRef, ciphertext, size)
		if err != nil {
			return errors.Join(err, rows.Close())
		}
		item.Created = time.UnixMilli(at).UTC()
		keepGoing, err := visit(item)
		if err != nil || !keepGoing {
			return errors.Join(err, rows.Close())
		}
	}
	return rows.Err()
}
