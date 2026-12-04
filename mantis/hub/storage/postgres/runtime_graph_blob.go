// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

type runtimeGraphObject struct {
	digest string
	size   int64
}

func (s *Schema) requireGraphBlobs() error {
	if s.graphBlobs == nil {
		return claimFault("VALIDATION", "Set MANTIS_GRAPH_BLOB_DIR to the shared graph object directory.")
	}
	return nil
}

func (s *Schema) runtimeGraphKeys(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, recordActive bool) (runtimePlanKeys, error) {
	// The existing content key ledger verifies the shared keyring for a project.
	// Graph envelopes use a separate derivation scope from OpenSpec documents.
	keys, err := s.runtimePlanKeys(ctx, tx, key, recordActive)
	keys.scope = "mantis-postgres-graph/v1:" + key.Tenant
	return keys, err
}

func runtimeGraphDirectory(ref storage.RuntimeRepositoryRef) string {
	return "repo_" + credentialDigest(ref.Tenant+"\x00"+ref.Project+"\x00"+ref.RepositoryID)
}

func graphDigest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func (s *Schema) writeRuntimeGraphBlob(ctx context.Context, ref storage.RuntimeRepositoryRef, keys runtimePlanKeys, artifact storage.RuntimeGraphArtifact) (runtimeGraphObject, error) {
	sealed, err := keys.seal(artifact.Body, "graph-blob/v1", ref.RepositoryID, artifact.Digest)
	if err != nil {
		return runtimeGraphObject{}, err
	}
	object := runtimeGraphObject{digest: graphDigest(sealed), size: int64(len(sealed))}
	return object, s.graphBlobs.Put(ctx, runtimeGraphDirectory(ref), object.digest, sealed)
}

func (s *Schema) openRuntimeGraphBlob(ctx context.Context, ref storage.RuntimeRepositoryRef, keys runtimePlanKeys, snapshot storage.GraphSnapshot, object runtimeGraphObject) ([]byte, error) {
	sealed, err := s.readRuntimeGraphEnvelope(ctx, ref, snapshot, object)
	if err != nil {
		return nil, err
	}
	return openRuntimeGraphEnvelope(keys, ref.RepositoryID, snapshot, sealed)
}

func (s *Schema) readRuntimeGraphEnvelope(ctx context.Context, ref storage.RuntimeRepositoryRef, snapshot storage.GraphSnapshot, object runtimeGraphObject) ([]byte, error) {
	if snapshot.ContentBytes <= 0 || snapshot.ContentBytes > codeindex.MaxArtifactBytes || object.digest == snapshot.ContentSHA256 ||
		object.size <= snapshot.ContentBytes || object.size > snapshot.ContentBytes+128 {
		return nil, errors.New("invalid protected graph object metadata")
	}
	file, err := s.graphBlobs.Open(ctx, runtimeGraphDirectory(ref), object.digest)
	if err != nil {
		return nil, err
	}
	sealed, readErr := io.ReadAll(io.LimitReader(file, object.size+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, err
	}
	if int64(len(sealed)) != object.size || graphDigest(sealed) != object.digest {
		return nil, errors.New("encrypted graph does not match its stored size or checksum")
	}
	return sealed, nil
}

func openRuntimeGraphEnvelope(keys runtimePlanKeys, repository string, snapshot storage.GraphSnapshot, sealed []byte) ([]byte, error) {
	raw, err := keys.open(sealed, "graph-blob/v1", repository, snapshot.ContentSHA256)
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != snapshot.ContentBytes || graphDigest(raw) != snapshot.ContentSHA256 {
		clear(raw)
		return nil, errors.New("decrypted graph does not match its published content checksum")
	}
	return raw, nil
}
