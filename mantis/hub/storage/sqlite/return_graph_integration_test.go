//go:build integration

// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestReturnGraphs_ReusesAnObjectAndRejectsAnUnwritableBlobPath(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "fixture.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := NewSchema(db, nil).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.ExecContext(ctx, `INSERT INTO projects(id) VALUES('demo');
		INSERT INTO repository_bindings(id,project,remote,openspec_root) VALUES('fixture','demo','fixture.invalid/repo','openspec')`); err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(dir, "content-keys.json")
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	if err := os.WriteFile(keyFile, []byte(fmt.Sprintf(`{"active":"fixture","keys":{"fixture":%q}}`, key)), 0600); err != nil {
		t.Fatal(err)
	}
	writer := &returnContentWriter{keyFile: keyFile}
	encode := json.NewEncoder(io.Discard)
	valid := graphblob.Local{Directory: filepath.Join(dir, "graphs")}
	blocked := graphblob.Local{Directory: keyFile}
	fixture := func(snapshot, commit, body string) storage.CutoverGraph {
		return storage.CutoverGraph{RepositoryRef: storage.RepositoryRef{Project: "demo", RepositoryID: "fixture"},
			GraphSnapshot: storage.GraphSnapshot{ID: snapshot, Commit: commit, ContentSHA256: cutoverGraphDigest([]byte(body)), ContentBytes: int64(len(body))},
			Body:          []byte(body)}
	}
	if added, err := importReturnGraph(ctx, tx, encode, writer, valid, fixture("first", "commit1", "graph")); !added || err != nil {
		t.Fatalf("first snapshot must publish one object, got %t, %v", added, err)
	}
	if added, err := importReturnGraph(ctx, tx, encode, writer, valid, fixture("second", "commit2", "graph")); added || err != nil {
		t.Fatalf("same digest must reuse the existing object, got %t, %v", added, err)
	}
	if added, err := importReturnGraph(ctx, tx, encode, writer, blocked, fixture("third", "commit3", "another graph")); added || err == nil {
		t.Fatal("the unavailable directory must not produce a snapshot")
	}
	missing := fixture("fourth", "commit4", "a missing repository")
	missing.RepositoryID = "unknown"
	if added, err := importReturnGraph(ctx, tx, encode, writer, valid, missing); added || err == nil {
		t.Fatal("the absent repository must not produce a graph reference")
	}
	var snapshots, objects int
	if err := tx.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM repository_graph_snapshots),
		(SELECT count(*) FROM repository_graph_objects)`).Scan(&snapshots, &objects); err != nil {
		t.Fatal(err)
	}
	if snapshots != 2 || objects != 1 {
		t.Fatalf("expected two snapshots sharing one object, got %d snapshots and %d objects", snapshots, objects)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if added, err := importReturnGraph(ctx, tx, encode, writer, valid, fixture("fifth", "commit5", "graph")); added || !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("a closed transaction must prevent importing the snapshot, got %t, %v", added, err)
	}
}

func TestReturnGraphs_RejectsAnUnavailableSourceStream(t *testing.T) {
	encode := json.NewEncoder(io.Discard)
	counts := make(map[string]int64)
	if err := importReturnGraphs(t.Context(), nil, nil, counts, encode, nil, ""); err != nil || len(counts) != 0 {
		t.Fatalf("an empty graph input must succeed without importing rows, got %v", err)
	}
	open := func(context.Context) (storage.CutoverGraphs, error) { return nil, io.ErrUnexpectedEOF }
	if err := importReturnGraphs(t.Context(), nil, open, counts, encode, nil, ""); !errors.Is(err, io.ErrUnexpectedEOF) || len(counts) != 0 {
		t.Fatalf("an unavailable stream must fail without importing rows, got %v", err)
	}
}
