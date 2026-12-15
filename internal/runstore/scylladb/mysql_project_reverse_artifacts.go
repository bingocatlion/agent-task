// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

type scyllaReverseArtifactRef struct{ run, blob string }

func (codec *scyllaReverseCodec) collectArtifacts(ctx context.Context) error {
	store := codec.target.artifactStore()
	manifests := make(map[string]ScyllaMySQLReverseNativeRow)
	chunks := make(map[gocql.UUID][]ScyllaMySQLReverseNativeRow)
	for _, row := range codec.archive.byTable[artifactBlobTable] {
		manifests[row.text("artifact_key")] = row
	}
	for _, row := range codec.archive.byTable[artifactChunkTable] {
		var upload gocql.UUID
		if raw := row.cell("upload_id"); len(raw) != len(upload) {
			return errors.New("ScyllaDB reverse history found an invalid artifact upload identifier")
		} else {
			copy(upload[:], raw)
		}
		chunks[upload] = append(chunks[upload], row)
	}
	// The frozen proof independently verified every original imported blob.
	// Account for its exact storage identities before adding native blobs.
	for _, root := range codec.originalRoots() {
		if root.Root == nil {
			return errors.New("ScyllaDB reverse history has an incomplete original Run artifact roster")
		}
		run := root.Root.Run.ID
		for _, item := range root.Artifacts {
			artifact := item.Header.Verified
			key := artifactAddress(run, artifact.BlobID)
			if artifact.BlobID == "" {
				key = mySQLInlineArtifactAddress(run, artifact.ID)
			}
			if _, found := manifests[key]; !found {
				continue // shared original references were already verified above
			}
			manifest, err := store.manifestAt(ctx, key, run, artifact.BlobID, gocql.LocalQuorum)
			if err != nil {
				return err
			}
			if len(chunks[manifest.upload]) != manifest.chunks {
				return errors.New("ScyllaDB reverse history found detached original artifact chunks")
			}
			delete(chunks, manifest.upload)
			delete(manifests, key)
		}
	}
	verified := make(map[scyllaReverseArtifactRef]artifactManifest)
	for _, id := range codec.runIDs {
		run := codec.runs[id].run
		for _, artifact := range run.Artifacts {
			node := run.Nodes[artifact.NodeID]
			if artifact.RunID != id || artifact.ID == "" || artifact.BlobID == "" || artifact.Content != "" || node == nil ||
				artifact.Attempt <= 0 || artifact.Attempt > node.Attempt || artifact.CreatedAt.IsZero() {
				return errors.New("ScyllaDB reverse history found an artifact outside its exact native Run, node or attempt")
			}
			ref := scyllaReverseArtifactRef{id, artifact.BlobID}
			manifest, found := verified[ref]
			if !found {
				key := artifactAddress(id, artifact.BlobID)
				if _, found := manifests[key]; !found {
					return errors.New("ScyllaDB reverse history has no exact native artifact manifest")
				}
				var err error
				manifest, err = store.manifest(ctx, id, artifact.BlobID, gocql.LocalQuorum)
				if err != nil {
					return err
				}
				if err := codec.addArtifactBlob(manifest, chunks[manifest.upload]); err != nil {
					return err
				}
				delete(chunks, manifest.upload)
				delete(manifests, key)
				verified[ref] = manifest
			}
			if artifact.Size != manifest.size || artifact.SHA256 != manifest.digest {
				return errors.New("ScyllaDB reverse history has an artifact that differs from its native manifest")
			}
			if err := codec.addArtifactRow(artifact); err != nil {
				return err
			}
		}
	}
	if len(manifests)+len(chunks) != 0 {
		return errors.New("ScyllaDB reverse history found detached or unpublished native artifact data")
	}
	return nil
}

func (codec *scyllaReverseCodec) addArtifactRow(artifact domain.Artifact) error {
	codec.requiresTextWidth("run_artifacts.id", artifact.ID, 64)
	codec.requiresTextWidth("run_artifacts.run_id", artifact.RunID, 64)
	codec.requiresTextWidth("run_artifacts.node_id", artifact.NodeID, 64)
	codec.requiresTextWidth("run_artifacts.blob_id", artifact.BlobID, 64)
	codec.requiresTextWidth("run_artifacts.name", artifact.Name, 128)
	codec.requiresTextWidth("run_artifacts.path", artifact.Path, 512)
	codec.requiresTextWidth("run_artifacts.media_type", artifact.MediaType, 128)
	codec.requiresTextWidth("run_artifacts.repository_dir", artifact.RepositoryDir, 128)
	return codec.add("run_artifacts", map[string]any{"id": artifact.ID, "run_id": artifact.RunID, "node_id": artifact.NodeID,
		"attempt": int64(artifact.Attempt), "name": artifact.Name, "path": artifact.Path, "media_type": artifact.MediaType,
		"size_bytes": artifact.Size, "sha256": artifact.SHA256, "repository_dir": artifact.RepositoryDir, "content": "",
		"blob_id": artifact.BlobID, "created_at": codec.date("run_artifacts.created_at", artifact.CreatedAt)})
}

func (codec *scyllaReverseCodec) addArtifactBlob(manifest artifactManifest, chunks []ScyllaMySQLReverseNativeRow) error {
	codec.requiresTextWidth("run_artifact_blobs.id", manifest.blobID, 64)
	codec.requiresTextWidth("run_artifact_blobs.run_id", manifest.runID, 64)
	codec.requiresTextWidth("run_artifact_blob_chunks.run_id", manifest.runID, 64)
	codec.requiresTextWidth("run_artifact_blob_chunks.blob_id", manifest.blobID, 64)
	if len(chunks) != manifest.chunks {
		return errors.New("ScyllaDB reverse history has incomplete native artifact chunks")
	}
	slices.SortFunc(chunks, func(a, b ScyllaMySQLReverseNativeRow) int {
		return cmp.Compare(a.number("sequence"), b.number("sequence"))
	})
	hash := sha256.New()
	var size int64
	for i, row := range chunks {
		body := row.cell("data")
		length := len(body)
		if row.number("sequence") != int64(i) || length == 0 || length > runstore.ArtifactChunkBytes ||
			i < len(chunks)-1 && length != runstore.ArtifactChunkBytes || row.text("digest") != artifactDigest(body) {
			return errors.New("ScyllaDB reverse history has changed native artifact chunk content or order")
		}
		hash.Write(body)
		size += int64(length)
		if err := codec.add("run_artifact_blob_chunks", map[string]any{"run_id": manifest.runID, "blob_id": manifest.blobID,
			"sequence": int64(i), "data": body}); err != nil {
			return err
		}
	}
	if size != manifest.size || hex.EncodeToString(hash.Sum(nil)) != manifest.digest {
		return errors.New("ScyllaDB reverse history has changed native artifact content")
	}
	return codec.add("run_artifact_blobs", map[string]any{"run_id": manifest.runID, "id": manifest.blobID, "size": size, "digest": manifest.digest})
}
