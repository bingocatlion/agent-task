// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func importReturnGraphs(ctx context.Context, tx *sql.Tx, open func(context.Context) (storage.CutoverGraphs, error), copied map[string]int64,
	encode *json.Encoder, writer *returnContentWriter, directory string) error {
	if open == nil {
		return nil
	}
	if err := encode.Encode("repository_graph_snapshots"); err != nil {
		return err
	}
	rows, err := open(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var snapshots, objects int64
	blobs := graphblob.Local{Directory: directory}
	for rows.Next() {
		graph, err := rows.Graph(ctx)
		if err != nil {
			return fmt.Errorf("read frozen PostgreSQL graph: %w", err)
		}
		added, err := importReturnGraph(ctx, tx, encode, writer, blobs, graph)
		clear(graph.Body)
		if err != nil {
			return fmt.Errorf("stage protected SQLite graph: %w", err)
		}
		snapshots++
		if added {
			objects++
		}
	}
	copied["repository_graph_snapshots"], copied["repository_graph_objects"] = snapshots, objects
	return errors.Join(rows.Err(), rows.Close())
}

func importReturnGraph(ctx context.Context, tx *sql.Tx, encode *json.Encoder, writer *returnContentWriter, blobs graphblob.Local,
	graph storage.CutoverGraph) (bool, error) {
	if err := encode.Encode(struct {
		storage.RepositoryRef
		storage.GraphSnapshot
	}{graph.RepositoryRef, graph.GraphSnapshot}); err != nil {
		return false, err
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM repository_graph_objects WHERE repository_id=? AND content_sha256=?)`,
		graph.RepositoryID, graph.ContentSHA256).Scan(&exists); err != nil {
		return false, err
	}
	if !exists {
		if err := writeReturnGraphBlob(ctx, tx, writer, blobs, graph); err != nil {
			return false, err
		}
	}
	coverage, err := json.Marshal(graph.Coverage)
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO repository_graph_snapshots
		(id,repository_id,commit_oid,indexer_version,config_sha256,content_sha256,content_bytes,coverage_json,created)
		VALUES(?,?,?,?,?,?,?,?,?)`, graph.ID, graph.RepositoryID, graph.Commit, graph.IndexerVersion, graph.IndexConfigSHA256,
		graph.ContentSHA256, graph.ContentBytes, string(coverage), graph.CreatedAt.UnixMilli())
	return !exists, err
}

func writeReturnGraphBlob(ctx context.Context, tx *sql.Tx, writer *returnContentWriter, blobs graphblob.Local, graph storage.CutoverGraph) error {
	binding, err := json.Marshal([]string{"graph-blob/v1", graph.RepositoryID, graph.ContentSHA256})
	if err != nil {
		return err
	}
	sealed, err := writer.seal(ctx, tx, storage.ReturnContent{Project: graph.Project, Binding: binding, Body: graph.Body})
	if err != nil {
		return err
	}
	physical := cutoverGraphDigest(sealed)
	if err := blobs.Put(ctx, graph.RepositoryID, physical, sealed); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO repository_graph_objects(repository_id,content_sha256,object_sha256,object_bytes)
		VALUES(?,?,?,?)`, graph.RepositoryID, graph.ContentSHA256, physical, len(sealed))
	return err
}
