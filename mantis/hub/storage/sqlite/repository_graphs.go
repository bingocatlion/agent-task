// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

func StartGraphBuild(ctx context.Context, tx *sql.Tx, out storage.GraphBuild, now int64) (storage.GraphBuild, error) {
	err := tx.QueryRowContext(ctx, `SELECT id FROM repository_graph_snapshots
		WHERE repository_id=? AND commit_oid=? AND indexer_version=? AND config_sha256=?`,
		out.RepositoryID, out.Commit, out.IndexerVersion, out.IndexConfigSHA256).Scan(&out.SnapshotID)
	if err == nil {
		out.State = "ready"
	} else if !errors.Is(err, sql.ErrNoRows) {
		return storage.GraphBuild{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO repository_graph_builds
		(id,repository_id,branch,commit_oid,indexer_version,config_sha256,state,snapshot_id,created)
		VALUES(?,?,?,?,?,?,?,NULLIF(?,''),?)`,
		out.ID, out.RepositoryID, out.Branch, out.Commit, out.IndexerVersion, out.IndexConfigSHA256, out.State, out.SnapshotID, now)
	if err != nil {
		return storage.GraphBuild{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO repository_graph_targets(repository_id,branch,desired_build_id,current_snapshot_id)
		VALUES(?,?,?,NULLIF(?,''))
		ON CONFLICT(repository_id,branch) DO UPDATE SET desired_build_id=excluded.desired_build_id,
		current_snapshot_id=COALESCE(excluded.current_snapshot_id,repository_graph_targets.current_snapshot_id)`,
		out.RepositoryID, out.Branch, out.ID, out.SnapshotID)
	return out, err
}

func ReadGraphTarget(ctx context.Context, tx *sql.Tx, ref storage.RepositoryRef, branch string) (*storage.GraphBuild, string, error) {
	current := storage.GraphBuild{GraphBuildInput: storage.GraphBuildInput{RepositoryRef: ref, Branch: branch}}
	var snapshot string
	err := tx.QueryRowContext(ctx, `SELECT b.id,b.commit_oid,b.indexer_version,b.config_sha256,b.state,
		COALESCE(b.snapshot_id,''),b.failure_code,COALESCE(t.current_snapshot_id,'')
		FROM repository_graph_targets t JOIN repository_graph_builds b ON b.id=t.desired_build_id
		WHERE t.repository_id=? AND t.branch=?`, ref.RepositoryID, branch).
		Scan(&current.ID, &current.Commit, &current.IndexerVersion, &current.IndexConfigSHA256,
			&current.State, &current.SnapshotID, &current.FailureCode, &snapshot)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", nil
	}
	return &current, snapshot, err
}

func ReadGraphSnapshot(ctx context.Context, q rowReader, repo, id string) (storage.GraphSnapshot, error) {
	out := storage.GraphSnapshot{ID: id}
	var coverage []byte
	var at int64
	err := q.QueryRowContext(ctx, `SELECT commit_oid,indexer_version,config_sha256,content_sha256,content_bytes,coverage_json,created
		FROM repository_graph_snapshots WHERE repository_id=? AND id=?`, repo, id).
		Scan(&out.Commit, &out.IndexerVersion, &out.IndexConfigSHA256, &out.ContentSHA256, &out.ContentBytes, &coverage, &at)
	if err != nil {
		return storage.GraphSnapshot{}, err
	}
	out.CreatedAt = time.UnixMilli(at).UTC()
	err = json.Unmarshal(coverage, &out.Coverage)
	return out, err
}

func ReadGraphBuild(ctx context.Context, q rowReader, ref storage.RepositoryRef, id string) (storage.GraphBuild, error) {
	build := storage.GraphBuild{ID: id, GraphBuildInput: storage.GraphBuildInput{RepositoryRef: ref}}
	err := q.QueryRowContext(ctx, `SELECT branch,commit_oid,indexer_version,config_sha256,state,
		COALESCE(snapshot_id,''),failure_code FROM repository_graph_builds WHERE id=? AND repository_id=?`,
		id, ref.RepositoryID).Scan(&build.Branch, &build.Commit, &build.IndexerVersion, &build.IndexConfigSHA256,
		&build.State, &build.SnapshotID, &build.FailureCode)
	return build, err
}

func FailGraphBuild(ctx context.Context, tx *sql.Tx, repository, id, code string) (bool, error) {
	result, err := tx.ExecContext(ctx, `UPDATE repository_graph_builds SET state='failed',failure_code=?
		WHERE id=? AND repository_id=? AND state='building'`, code, id, repository)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	return changed != 0, err
}

func InsertGraphSnapshot(ctx context.Context, tx *sql.Tx, repository string, snapshot storage.GraphSnapshot) error {
	coverage, err := json.Marshal(snapshot.Coverage)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO repository_graph_snapshots
		(id,repository_id,commit_oid,indexer_version,config_sha256,content_sha256,content_bytes,coverage_json,created)
		VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING`,
		snapshot.ID, repository, snapshot.Commit, snapshot.IndexerVersion, snapshot.IndexConfigSHA256,
		snapshot.ContentSHA256, snapshot.ContentBytes, coverage, snapshot.CreatedAt.UnixMilli())
	return err
}

func ReadyGraphBuild(ctx context.Context, tx *sql.Tx, build storage.GraphBuild, snapshot string) error {
	_, err := tx.ExecContext(ctx, `UPDATE repository_graph_builds SET state='ready',snapshot_id=?,failure_code=''
		WHERE id=? AND repository_id=?`, snapshot, build.ID, build.RepositoryID)
	return err
}

func SetCurrentGraphSnapshot(ctx context.Context, tx *sql.Tx, build storage.GraphBuild, snapshot string) (bool, error) {
	result, err := tx.ExecContext(ctx, `UPDATE repository_graph_targets SET current_snapshot_id=?
		WHERE repository_id=? AND branch=? AND desired_build_id=?`, snapshot, build.RepositoryID, build.Branch, build.ID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

const graphSnapshotGrant = `EXISTS (
	SELECT 1 FROM repository_graph_builds b
	JOIN repository_ref_grants g ON g.repository_id=b.repository_id AND g.branch=b.branch
	WHERE b.repository_id=s.repository_id AND b.snapshot_id=s.id AND g.agent_id=?
)`

func ReadVisibleCommitGraphSnapshotID(ctx context.Context, tx *sql.Tx, repository, commit string, restricted bool, agent string) (string, error) {
	var id string
	err := tx.QueryRowContext(ctx, `SELECT s.id FROM repository_graph_snapshots s WHERE s.repository_id=? AND s.commit_oid=?
		AND (NOT ? OR `+graphSnapshotGrant+`) ORDER BY s.created DESC,s.id DESC LIMIT 1`,
		repository, commit, restricted, agent).Scan(&id)
	return id, err
}

func CheckGraphSnapshotGrant(ctx context.Context, tx *sql.Tx, repository, snapshot, agent string) error {
	var allowed int
	return tx.QueryRowContext(ctx, `SELECT 1 FROM repository_graph_snapshots s WHERE s.repository_id=? AND s.id=?
		AND `+graphSnapshotGrant, repository, snapshot, agent).Scan(&allowed)
}
