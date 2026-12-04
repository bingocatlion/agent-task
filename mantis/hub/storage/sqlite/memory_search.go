// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

const MemoryJoinTombstone = ` LEFT JOIN memory_tombstones t ON t.project=m.project AND t.task_id=m.task_id
	AND t.scope=m.scope AND t.owner=m.owner AND t.key=m.key`
const MemoryVisibleVersion = `m.version>COALESCE(t.through_version,0)`
const MemoryCurrentVersion = `m.version=(SELECT MAX(v.version) FROM memories v WHERE v.project=m.project
	AND v.task_id=m.task_id AND v.scope=m.scope AND v.owner=m.owner AND v.key=m.key)`

// MemoryBodyReader opens a versioned body using the caller's content protection.
type MemoryBodyReader func(storage.MemoryRef, []byte, int) (string, error)

type MemorySearchQuery struct {
	Ref          storage.MemoryRef
	Text         string
	ActorID      string
	ProjectOwner bool
	History      bool
}

// SearchMemory evaluates the optional projection and the authoritative rows
// inside the caller's authorized transaction.
func SearchMemory(ctx context.Context, tx *sql.Tx, query MemorySearchQuery, open MemoryBodyReader) ([]storage.RuntimeMemoryRecord, error) {
	const maxResults = 100
	ref := query.Ref
	term, sqlLimit := strings.ToLower(query.Text), maxResults
	if term != "" {
		sqlLimit = -1 // Apply the result cap after matching authorized plaintext.
	}
	args := []any{ref.Project, ref.Scope, ref.Scope, ref.TaskID, ref.TaskID, ref.Key, ref.Key,
		query.ProjectOwner, ref.Scope, query.ProjectOwner, query.ActorID, query.History}
	filter := ""
	if phrase := memoryFTSPhrase(term); phrase != "" && (ref.Scope == "" || ref.Scope == "project" || ref.Scope == "task") {
		useIndex, err := tryMemorySearchIndex(ctx, tx, open, ref.Project)
		if err != nil {
			return nil, err
		}
		if useIndex {
			filter = memoryFTSFilter
			args = append(args, phrase)
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT m.task_id,m.scope,m.owner,m.key,m.version,m.body,m.body_size,m.author,m.created
		FROM memories m`+MemoryJoinTombstone+` WHERE m.project=? AND (?='' OR m.scope=?)
		AND (?='' OR m.task_id=?) AND (?='' OR m.key=?)
		AND (m.scope!='file' OR (? AND ?='file')) AND (m.scope!='agent' OR ? OR m.owner=?)
		AND `+MemoryVisibleVersion+` AND (? OR `+MemoryCurrentVersion+`)`+filter+`
		ORDER BY m.created DESC,m.key,m.version DESC LIMIT ?`, append(args, sqlLimit)...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []storage.RuntimeMemoryRecord{}
	for len(out) < maxResults && rows.Next() {
		row := storage.RuntimeMemoryRecord{MemoryRef: storage.MemoryRef{Project: ref.Project}}
		var at int64
		var ciphertext []byte
		var size int
		if err := rows.Scan(&row.TaskID, &row.Scope, &row.Owner, &row.Key, &row.Version, &ciphertext, &size, &row.Author, &at); err != nil {
			return nil, err
		}
		row.Body, err = open(row.MemoryRef, ciphertext, size)
		if err != nil {
			return nil, err
		}
		if term == "" || strings.Contains(strings.ToLower(row.Body), term) {
			row.Created = time.UnixMilli(at).UTC()
			out = append(out, row)
		}
	}
	return out, rows.Err()
}

func RebuildMemorySearch(ctx context.Context, tx *sql.Tx, project string, open MemoryBodyReader) (storage.MemorySearchIndexReport, error) {
	generation, err := syncMemorySearch(ctx, tx, open, project, true)
	if err != nil {
		return storage.MemorySearchIndexReport{}, err
	}
	out := storage.MemorySearchIndexReport{Project: project, Generation: generation}
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM temp.hub_memory_fts_refs WHERE project=?`, project).Scan(&out.Indexed)
	return out, err
}
