// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
)

type memorySyncBaseline struct {
	Version        int                `json:"version"`
	RemoteDigest   string             `json:"remote_digest"`
	LocalDigest    string             `json:"local_digest"`
	ConflictID     string             `json:"conflict_id,omitempty"`
	ConflictDigest string             `json:"conflict_digest,omitempty"`
	Pending        *memorySyncPending `json:"pending,omitempty"`
}

type memorySyncPending struct {
	RequestID    string `json:"request_id"`
	InputSHA256  string `json:"input_sha256"`
	LocalDigest  string `json:"local_digest"`
	StoredDigest string `json:"stored_digest,omitempty"`
}

func pendingMemoryPaths(ctx context.Context, state *sql.DB) ([]string, error) {
	rows, err := state.QueryContext(ctx, `SELECT path FROM memory_sync_state WHERE json_type(baseline, '$.pending') = 'object'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var paths []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	return paths, rows.Err()
}

func openMemorySyncState(ctx context.Context, directory, identity string) (*sql.DB, error) {
	if directory == "" {
		config, err := os.UserConfigDir()
		if err != nil {
			return nil, err
		}
		directory = filepath.Join(config, "Mantis", "memory-sync")
	}
	directory, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	filename := filepath.Join(directory, ruleChecksum(identity)+".sqlite")
	file, err := os.OpenFile(filename, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		if err := file.Close(); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(filename)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("memory sync state must be a regular file")
	}
	uri := url.URL{Scheme: "file", Path: filepath.ToSlash(filename), RawQuery: "_txlock=immediate&_pragma=busy_timeout(5000)"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS memory_sync_state (path TEXT PRIMARY KEY, baseline TEXT NOT NULL)`); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func memoryBaseline(ctx context.Context, tx *sql.Tx, path string) (memorySyncBaseline, error) {
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT baseline FROM memory_sync_state WHERE path=?`, path).Scan(&raw)
	var out memorySyncBaseline
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(raw, &out)
	return out, err
}

func saveMemoryBaseline(ctx context.Context, tx *sql.Tx, path string, value memorySyncBaseline) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO memory_sync_state(path,baseline) VALUES(?,?)
		ON CONFLICT(path) DO UPDATE SET baseline=excluded.baseline`, path, raw)
	return err
}
