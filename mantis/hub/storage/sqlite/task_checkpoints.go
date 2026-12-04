// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"mantis.local/mantis/hub/storage"
)

func ReadLatestTaskCheckpoint(ctx context.Context, tx *sql.Tx, task string) (storage.TaskCheckpoint, error) {
	var out storage.TaskCheckpoint
	var payload string
	var at int64
	err := tx.QueryRowContext(ctx, `SELECT version,author,payload,updated FROM task_snapshot_versions
		WHERE task_id=? ORDER BY version DESC LIMIT 1`, task).
		Scan(&out.Version, &out.Author, &payload, &at)
	if err != nil {
		return out, err
	}
	out.SavedAt = time.UnixMilli(at).UTC()
	err = json.Unmarshal([]byte(payload), &out.Snapshot)
	return out, err
}

func ListTaskCheckpointSummaries(ctx context.Context, tx *sql.Tx, task string, before int64, limit int) ([]storage.TaskCheckpointSummary, error) {
	rows, err := tx.QueryContext(ctx, `SELECT version,author,updated,
		COALESCE(json_extract(payload,'$.branch'),''),COALESCE(json_extract(payload,'$.commit'),'')
		FROM task_snapshot_versions WHERE task_id=? AND (?=0 OR version<?)
		ORDER BY version DESC LIMIT ?`, task, before, before, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []storage.TaskCheckpointSummary{}
	for rows.Next() {
		var item storage.TaskCheckpointSummary
		var at int64
		if err := rows.Scan(&item.Version, &item.Author, &at, &item.Branch, &item.Commit); err != nil {
			return nil, err
		}
		item.SavedAt = time.UnixMilli(at).UTC()
		out = append(out, item)
	}
	return out, rows.Err()
}

func ListRecentTaskNotes(ctx context.Context, tx *sql.Tx, task string, limit int) ([]storage.RuntimeNote, error) {
	rows, err := tx.QueryContext(ctx, `SELECT seq,author,kind,body,created
		FROM task_notes WHERE task_id=? ORDER BY seq DESC LIMIT ?`, task, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	notes := []storage.RuntimeNote{}
	for rows.Next() {
		var note storage.RuntimeNote
		var at int64
		if err := rows.Scan(&note.ID, &note.Author, &note.Kind, &note.Body, &at); err != nil {
			return nil, err
		}
		note.Created = time.UnixMilli(at).UTC()
		notes = append(notes, note)
	}
	return notes, rows.Err()
}
