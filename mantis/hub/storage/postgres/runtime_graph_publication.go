// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func graphSnapshotID(ref storage.RuntimeRepositoryRef, build storage.GraphBuild) string {
	return "graph_" + credentialDigest(ref.RepositoryID+"\x00"+build.Commit+"\x00"+build.IndexerVersion+"\x00"+build.IndexConfigSHA256)
}

const graphSnapshotFields = `s.id,s.commit_oid,s.indexer_version,s.config_sha256,s.content_sha256,s.content_bytes,
	s.coverage,s.created_at,s.object_sha256,s.object_bytes`

func readRuntimeGraphSnapshot(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, id string) (storage.GraphSnapshot, runtimeGraphObject, error) {
	return scanRuntimeGraphSnapshot(tx.QueryRow(ctx, `SELECT `+graphSnapshotFields+` FROM mantis.repository_graph_snapshots s
		WHERE s.tenant_id=$1 AND s.project_id=$2 AND s.repository_id=$3 AND s.id=$4`, ref.Tenant, ref.Project, ref.RepositoryID, id))
}

func scanRuntimeGraphSnapshot(row pgx.Row) (storage.GraphSnapshot, runtimeGraphObject, error) {
	var snapshot storage.GraphSnapshot
	var object runtimeGraphObject
	err := row.Scan(&snapshot.ID, &snapshot.Commit, &snapshot.IndexerVersion, &snapshot.IndexConfigSHA256, &snapshot.ContentSHA256,
		&snapshot.ContentBytes, &snapshot.Coverage, &snapshot.CreatedAt, &object.digest, &object.size)
	snapshot.CreatedAt = snapshot.CreatedAt.UTC()
	return snapshot, object, err
}

func (s *Schema) PublishRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, expected storage.GraphBuild, artifact storage.RuntimeGraphArtifact) (storage.GraphPublication, error) {
	return s.publishRuntimeGraphOn(ctx, s.pool, ref, credential, expected, artifact)
}

func (s *Schema) publishRuntimeGraphOn(ctx context.Context, writer transactionStarter, ref storage.RuntimeRepositoryRef, credential string, expected storage.GraphBuild, artifact storage.RuntimeGraphArtifact) (storage.GraphPublication, error) {
	if err := s.requireGraphBlobs(); err != nil {
		return storage.GraphPublication{}, err
	}
	var out storage.GraphPublication
	request, err := storage.NewGraphPublicationRequest(storage.RepositoryRef{Project: ref.Project, RepositoryID: ref.RepositoryID},
		expected.ID, artifact.Digest, artifact.RequestID)
	if err != nil {
		return out, err
	}
	if artifact.RequestID != "" && (len(artifact.Body) == 0 || graphDigest(artifact.Body) != artifact.Digest) {
		return out, claimFault("VALIDATION", "Graph artifact SHA-256 does not match its bytes.")
	}
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if err := lockGraphUse(ctx, tx); err != nil {
			return err
		}
		actor, now, err := lockReviewActor(ctx, tx, ref.ProjectKey, credential, true)
		if err != nil {
			return err
		}
		build, err := readPublicationBuild(ctx, tx, ref, expected)
		if err != nil {
			return err
		}
		receipts := commandReceipts{tx: tx, tenant: ref.Tenant}
		if saved, found, err := request.Find(ctx, receipts.Find); err != nil || found {
			out = saved
			return err
		}
		snapshot, err := s.publishRuntimeGraphSnapshot(ctx, tx, ref, build, artifact, now)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE mantis.repository_graph_builds SET snapshot_id=$5,state='ready',failure_code=''
			WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND id=$4`, ref.Tenant, ref.Project, ref.RepositoryID, build.ID, snapshot.ID); err != nil {
			return err
		}
		inventory, err := readRuntimeBranchInventory(ctx, tx, ref)
		if err != nil {
			return err
		}
		out = storage.GraphPublication{Snapshot: snapshot}
		if graphBranchHead(inventory, build.Branch) == build.Commit {
			result, err := tx.Exec(ctx, `UPDATE mantis.repository_graph_targets SET current_snapshot_id=$6
				WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND branch=$4 AND desired_build_id=$5`,
				ref.Tenant, ref.Project, ref.RepositoryID, build.Branch, build.ID, snapshot.ID)
			if err != nil {
				return err
			}
			out.Current = result.RowsAffected() == 1
		}
		if artifact.RequestID == "" {
			return nil
		}
		if _, err := appendTaskEvent(ctx, tx, ref.ProjectKey, "", actor.id, storage.GraphPublicationEvent, "", now); err != nil {
			return err
		}
		return request.Save(ctx, receipts, out)
	})
	return recoverProjectOwnerCommand(ctx, s, ref.ProjectKey, credential, artifact.RequestID, out, err, func(tx pgx.Tx) (storage.GraphPublication, error) {
		if _, err := readPublicationBuild(ctx, tx, ref, expected); err != nil {
			return storage.GraphPublication{}, err
		}
		receipts := commandReceipts{tx, ref.Tenant}
		return requireTaskCommandReceipt(request.Find(ctx, receipts.Find))
	})
}

func readPublicationBuild(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, expected storage.GraphBuild) (storage.GraphBuild, error) {
	build, err := readRuntimeGraphBuild(ctx, tx, ref, expected.ID)
	if err == nil && (build.Commit != expected.Commit || build.Profile != expected.Profile) {
		err = claimFault("CONFLICT", "Graph commit and indexing profile must match the prepared build.")
	}
	return build, err
}

func (s *Schema) publishRuntimeGraphSnapshot(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, build storage.GraphBuild, artifact storage.RuntimeGraphArtifact, now time.Time) (storage.GraphSnapshot, error) {
	id := graphSnapshotID(ref, build)
	snapshot, previousObject, err := readRuntimeGraphSnapshot(ctx, tx, ref, id)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return snapshot, err
	}
	exists := err == nil
	if exists && snapshot.ContentSHA256 != artifact.Digest {
		return snapshot, claimFault("CONFLICT", "A different artifact is already published for this commit and indexing profile.")
	}
	keys, err := s.runtimeGraphKeys(ctx, tx, ref.ProjectKey, true)
	if err != nil {
		return snapshot, err
	}
	if exists {
		if _, err := s.openRuntimeGraphBlob(ctx, ref, keys, snapshot, previousObject); err == nil {
			return snapshot, nil
		}
	}
	object, err := s.writeRuntimeGraphBlob(ctx, ref, keys, artifact)
	if err != nil {
		return snapshot, err
	}
	if exists {
		_, err = tx.Exec(ctx, `UPDATE mantis.repository_graph_snapshots SET object_sha256=$5,object_bytes=$6
			WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND id=$4`,
			ref.Tenant, ref.Project, ref.RepositoryID, id, object.digest, object.size)
		return snapshot, err
	}
	snapshot = storage.GraphSnapshot{ID: id, Commit: build.Commit, Profile: build.Profile, ContentSHA256: artifact.Digest,
		ContentBytes: int64(len(artifact.Body)), Coverage: artifact.Coverage, CreatedAt: now.UTC().Truncate(time.Microsecond)}
	return snapshot, insertRuntimeGraphSnapshot(ctx, tx, ref, snapshot, object)
}

func insertRuntimeGraphSnapshot(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, snapshot storage.GraphSnapshot, object runtimeGraphObject) error {
	_, err := tx.Exec(ctx, `INSERT INTO mantis.repository_graph_snapshots
		(tenant_id,project_id,repository_id,id,commit_oid,indexer_version,config_sha256,content_sha256,content_bytes,coverage,created_at,object_sha256,object_bytes)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, ref.Tenant, ref.Project, ref.RepositoryID, snapshot.ID, snapshot.Commit,
		snapshot.IndexerVersion, snapshot.IndexConfigSHA256, snapshot.ContentSHA256, snapshot.ContentBytes,
		snapshot.Coverage, snapshot.CreatedAt, object.digest, object.size)
	return err
}
