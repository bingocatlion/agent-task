// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

const memoryCoordinate = `json_array(m.task_id,m.scope,m.owner,m.key)`

func memoryFTSPhrase(term string) string {
	characterCount := utf8.RuneCountInString(term)
	if characterCount < 3 || characterCount > 256 || !utf8.ValidString(term) || strings.ContainsRune(term, 0) {
		return ""
	}
	return `"` + strings.ReplaceAll(term, `"`, `""`) + `"`
}

const memoryFTSFilter = ` AND COALESCE((SELECT e.id IN (SELECT rowid FROM temp.hub_memory_fts WHERE hub_memory_fts MATCH ?)
	FROM temp.hub_memory_fts_refs e WHERE e.project=m.project AND e.coordinate=` + memoryCoordinate + ` AND e.version=m.version),1)`

func tryMemorySearchIndex(ctx context.Context, tx *sql.Tx, open MemoryBodyReader, project string) (bool, error) {
	if _, err := tx.ExecContext(ctx, `SAVEPOINT refresh_memory_search`); err != nil {
		return false, err
	}
	if _, err := syncMemorySearch(ctx, tx, open, project, false); err != nil {
		if _, rollbackErr := tx.ExecContext(ctx, `ROLLBACK TO refresh_memory_search`); rollbackErr != nil {
			return false, errors.Join(err, rollbackErr)
		}
		if _, releaseErr := tx.ExecContext(ctx, `RELEASE refresh_memory_search`); releaseErr != nil {
			return false, errors.Join(err, releaseErr)
		}
		slog.WarnContext(ctx, "Memory search index refresh failed; using authorized records", "project", project)
		return false, nil
	}
	_, err := tx.ExecContext(ctx, `RELEASE refresh_memory_search`)
	return err == nil, err
}

func prepareMemorySearch(ctx context.Context, tx *sql.Tx) error {
	var tempStore int
	if err := tx.QueryRowContext(ctx, `PRAGMA temp_store`).Scan(&tempStore); err != nil {
		return err
	}
	if tempStore != 2 {
		return errors.New("the memory search projection requires in-memory SQLite temporary storage")
	}
	var tables int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_temp_schema WHERE name IN
		('hub_memory_fts','hub_memory_fts_refs','hub_memory_fts_state')`).Scan(&tables); err != nil {
		return err
	}
	if tables == 3 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS temp.hub_memory_fts;
		DROP TABLE IF EXISTS temp.hub_memory_fts_refs;
		DROP TABLE IF EXISTS temp.hub_memory_fts_state;
		CREATE VIRTUAL TABLE temp.hub_memory_fts USING fts5(body,tokenize='trigram');
		CREATE TEMP TABLE hub_memory_fts_refs (id INTEGER PRIMARY KEY,project TEXT NOT NULL,coordinate TEXT NOT NULL,
			version INTEGER NOT NULL,UNIQUE(project,coordinate,version));
		CREATE TEMP TABLE hub_memory_fts_state (project TEXT PRIMARY KEY,generation INTEGER NOT NULL);`)
	return err
}

func syncMemorySearch(ctx context.Context, tx *sql.Tx, open MemoryBodyReader, project string, force bool) (int64, error) {
	if err := prepareMemorySearch(ctx, tx); err != nil {
		return 0, err
	}
	var generation, current int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT generation FROM memory_search_clock WHERE project=?),0)`, project).
		Scan(&generation); err != nil {
		return 0, err
	}
	err := tx.QueryRowContext(ctx, `SELECT generation FROM temp.hub_memory_fts_state WHERE project=?`, project).Scan(&current)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	switch {
	case force || errors.Is(err, sql.ErrNoRows) || current > generation:
		err = refreshMemorySearchCoordinate(ctx, tx, open, project, "")
	case current == generation:
		return generation, nil
	default:
		err = catchUpMemorySearch(ctx, tx, open, project, current, generation)
	}
	if err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO temp.hub_memory_fts_state(project,generation) VALUES(?,?)
		ON CONFLICT(project) DO UPDATE SET generation=excluded.generation`, project, generation)
	return generation, err
}

func catchUpMemorySearch(ctx context.Context, tx *sql.Tx, open MemoryBodyReader, project string, from, generation int64) error {
	rows, err := tx.QueryContext(ctx, `SELECT coordinate,generation FROM memory_search_outbox
		WHERE project=? AND generation>? ORDER BY generation`, project, from)
	if err != nil {
		return err
	}
	coordinates := []string{}
	var last int64
	for rows.Next() {
		var coordinate string
		if err := rows.Scan(&coordinate, &last); err != nil {
			return errors.Join(err, rows.Close())
		}
		coordinates = append(coordinates, coordinate)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if last != generation {
		return refreshMemorySearchCoordinate(ctx, tx, open, project, "")
	}
	for _, coordinate := range coordinates {
		if err := refreshMemorySearchCoordinate(ctx, tx, open, project, coordinate); err != nil {
			return err
		}
	}
	return nil
}

func refreshMemorySearchCoordinate(ctx context.Context, tx *sql.Tx, open MemoryBodyReader, project, coordinate string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM temp.hub_memory_fts WHERE rowid IN (SELECT id FROM temp.hub_memory_fts_refs
		WHERE project=? AND (?='' OR coordinate=?))`, project, coordinate, coordinate); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM temp.hub_memory_fts_refs WHERE project=? AND (?='' OR coordinate=?)`,
		project, coordinate, coordinate); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT m.task_id,m.scope,m.owner,m.key,m.version,m.body,m.body_size,`+memoryCoordinate+`
		FROM memories m`+MemoryJoinTombstone+` WHERE m.project=? AND m.scope IN ('project','task')
		AND (?='' OR `+memoryCoordinate+`=?) AND `+MemoryVisibleVersion, project, coordinate, coordinate)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		ref := storage.MemoryRef{Project: project}
		var content []byte
		var size int
		var key string
		if err := rows.Scan(&ref.TaskID, &ref.Scope, &ref.Owner, &ref.Key, &ref.Version, &content, &size, &key); err != nil {
			return err
		}
		body, err := open(ref, content, size)
		if err != nil {
			return err
		}
		if !utf8.ValidString(body) || strings.ContainsRune(body, 0) {
			continue // These bodies use the authoritative matcher for every term.
		}
		var id int64
		if err := tx.QueryRowContext(ctx, `INSERT INTO temp.hub_memory_fts_refs(project,coordinate,version)
			VALUES(?,?,?) RETURNING id`, project, key, ref.Version).Scan(&id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO temp.hub_memory_fts(rowid,body) VALUES(?,?)`, id, strings.ToLower(body)); err != nil {
			return err
		}
	}
	return rows.Err()
}
