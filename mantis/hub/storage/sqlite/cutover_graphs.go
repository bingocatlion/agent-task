// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"time"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

var cutoverGraphLinks = []cutoverProjection{
	{"repository_graph_builds", "project_id repository_id id branch commit_oid indexer_version config_sha256 state snapshot_id failure_code created_at",
		`SELECT r.project,b.repository_id,b.id,b.branch,b.commit_oid,b.indexer_version,b.config_sha256,b.state,b.snapshot_id,b.failure_code,b.created
		 FROM repository_graph_builds b JOIN repository_bindings r ON r.id=b.repository_id ORDER BY r.project,b.repository_id,b.id`},
	{"repository_graph_targets", "project_id repository_id branch desired_build_id current_snapshot_id",
		`SELECT r.project,t.repository_id,t.branch,t.desired_build_id,t.current_snapshot_id
		 FROM repository_graph_targets t JOIN repository_bindings r ON r.id=t.repository_id ORDER BY r.project,t.repository_id,t.branch`},
}

type cutoverGraphs struct {
	*sql.Rows
	keys      *storage.ContentKeyring
	namespace string
	blobs     graphblob.Local
}

func openCutoverGraphs(ctx context.Context, db catalogQuery, content cutoverContent, graphDir string) (storage.CutoverGraphs, error) {
	rows, err := db.QueryContext(ctx, `SELECT r.project,s.repository_id,s.id,s.commit_oid,s.indexer_version,s.config_sha256,
		s.content_sha256,s.content_bytes,s.coverage_json,s.created,o.object_sha256,o.object_bytes,o.legacy_cleanup_required
		FROM repository_graph_snapshots s JOIN repository_bindings r ON r.id=s.repository_id
		JOIN repository_graph_objects o ON o.repository_id=s.repository_id AND o.content_sha256=s.content_sha256
		ORDER BY r.project,s.repository_id,s.id`)
	if err != nil {
		return nil, err
	}
	return &cutoverGraphs{Rows: rows, keys: content.keys, namespace: content.namespace, blobs: graphblob.Local{Directory: graphDir}}, nil
}

func (g *cutoverGraphs) Graph(ctx context.Context) (storage.CutoverGraph, error) {
	var out storage.CutoverGraph
	var physical string
	var size, created int64
	var pending bool
	var coverage []byte
	if err := g.Scan(&out.Project, &out.RepositoryID, &out.ID, &out.Commit, &out.IndexerVersion, &out.IndexConfigSHA256,
		&out.ContentSHA256, &out.ContentBytes, &coverage, &created, &physical, &size, &pending); err != nil {
		return out, err
	}
	if pending || out.ContentBytes <= 0 || out.ContentBytes > codeindex.MaxArtifactBytes ||
		size <= out.ContentBytes || size > out.ContentBytes+128 || physical == out.ContentSHA256 {
		return out, errors.New("invalid protected SQLite graph reference")
	}
	if err := json.Unmarshal(coverage, &out.Coverage); err != nil {
		return out, err
	}
	file, err := g.blobs.Open(ctx, out.RepositoryID, physical)
	if err != nil {
		return out, err
	}
	sealed, err := io.ReadAll(io.LimitReader(file, size+1))
	if err := errors.Join(err, file.Close()); err != nil {
		return out, err
	}
	if int64(len(sealed)) != size || cutoverGraphDigest(sealed) != physical {
		return out, errors.New("frozen SQLite graph object does not match its checksum")
	}
	binding, err := json.Marshal([]string{"graph-blob/v1", out.RepositoryID, out.ContentSHA256})
	if err != nil {
		return out, err
	}
	body, err := g.keys.Open(g.namespace, out.Project, binding, sealed)
	if err != nil {
		return out, errors.New("a frozen SQLite graph failed content authentication")
	}
	if int64(len(body)) != out.ContentBytes || cutoverGraphDigest(body) != out.ContentSHA256 {
		clear(body)
		return out, errors.New("frozen SQLite graph does not match its published content checksum")
	}
	out.CreatedAt, out.Body = time.UnixMilli(created).UTC(), body
	return out, nil
}

func cutoverGraphDigest(body []byte) string {
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:])
}
