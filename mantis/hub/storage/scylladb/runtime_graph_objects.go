// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/hmac"
	"errors"
	"io"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

const (
	graphSnapshotFamily = "graph-snapshot"
	graphCommitFamily   = "graph-commit"
	graphKeyFamily      = "graph-content-keys"
)

type runtimeGraphObject struct {
	Digest string
	KeyID  string
	Size   int64
}

type runtimeGraphSnapshot struct {
	storage.GraphSnapshot
	Object  runtimeGraphObject
	Sources []string
}

// OpenTenantsWithGraphStorage configures a shared artifact store and project content keyring.
func OpenTenantsWithGraphStorage(ctx context.Context, cfg Config, blobs graphblob.LockingStore, keys *storage.ContentKeyring) (*TenantStore, error) {
	if blobs == nil || keys == nil || keys.ActiveID() == "" {
		return nil, errors.New("ScyllaDB graph storage requires a shared blob store and content keyring")
	}
	store, err := OpenTenantsWithContentKeys(ctx, cfg, keys)
	if err != nil {
		return nil, err
	}
	store.graphBlobs, store.graphKeys = blobs, keys
	return store, nil
}

func (s *TenantStore) requireGraphObjects() error {
	if s.graphBlobs == nil || s.graphKeys == nil || s.graphKeys.ActiveID() == "" {
		return runtimeFault("VALIDATION", "ScyllaDB graph storage requires a shared blob store and content keyring.")
	}
	return nil
}

func graphSnapshotID(ref storage.RuntimeRepositoryRef, commit string, profile codeindex.Profile) string {
	return "graph_" + contentRef([]byte(ref.RepositoryID+"\x00"+commit+"\x00"+profile.IndexerVersion+"\x00"+profile.IndexConfigSHA256))
}

func graphSnapshotKey(ref storage.RuntimeRepositoryRef, id string) string {
	return graphSnapshotFamily + "/" + ref.Project + "/" + ref.RepositoryID + "/" + id
}

func graphCommitKey(ref storage.RuntimeRepositoryRef, commit string) string {
	return graphCommitFamily + "/" + ref.Project + "/" + ref.RepositoryID + "/" + commit
}

func readRuntimeGraphSnapshot(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, id string) (runtimeGraphSnapshot, bool, error) {
	out, found, err := record[runtimeGraphSnapshot](ctx, snap, graphSnapshotKey(ref, id))
	if err != nil || !found {
		return out, found, err
	}
	if !validGraphSnapshot(ref, out, id) {
		return runtimeGraphSnapshot{}, false, ErrNodeIntegrity
	}
	return out, true, nil
}

func validGraphSnapshot(ref storage.RuntimeRepositoryRef, out runtimeGraphSnapshot, id string) bool {
	if out.ID != id || id != graphSnapshotID(ref, out.Commit, out.Profile) || !storage.ValidRepositoryCommit(out.Commit) ||
		!validGraphProfile(out.Profile) || !validNodeRef(out.ContentSHA256) || out.CreatedAt.IsZero() ||
		out.ContentBytes <= 0 || out.ContentBytes > codeindex.MaxArtifactBytes || out.Coverage.Scope != "." ||
		!validNodeRef(out.Object.Digest) || out.Object.Digest == out.ContentSHA256 ||
		out.Object.KeyID == "" || out.Object.Size <= out.ContentBytes || out.Object.Size > out.ContentBytes+128 ||
		!validStoredRefGrant(out.Sources) {
		return false
	}
	return true
}

func graphBlobDirectory(ref storage.RuntimeRepositoryRef) string {
	return "repo_" + contentRef([]byte(ref.Tenant+"\x00"+ref.Project+"\x00"+ref.RepositoryID))
}

func graphContentNamespace(ref storage.RuntimeRepositoryRef) string {
	return "mantis-scylladb-graph/v1:" + ref.Tenant
}

func graphObjectBinding(ref storage.RuntimeRepositoryRef, id, digest string) []byte {
	return []byte("graph-blob/v1\x00" + ref.RepositoryID + "\x00" + id + "\x00" + digest)
}

func (s *TenantStore) lockGraphUse(ctx context.Context, ref storage.RuntimeRepositoryRef) (io.Closer, error) {
	return s.lockGraphProject(ctx, ref.ProjectKey, false)
}

func (s *TenantStore) lockGraphProject(ctx context.Context, key storage.ProjectKey, exclusive bool) (io.Closer, error) {
	namespace := "project_" + contentRef([]byte(key.Tenant+"\x00"+key.Project))
	guard, err := s.graphBlobs.TryLock(ctx, namespace, exclusive)
	if errors.Is(err, graphblob.ErrLockBusy) {
		return nil, runtimeFault("CONFLICT", "Graph storage is busy. Retry after maintenance.")
	}
	return guard, err
}

func (s *TenantStore) stageGraphObject(ctx context.Context, ref storage.RuntimeRepositoryRef, id string, artifact storage.RuntimeGraphArtifact) (runtimeGraphObject, error) {
	sealed, err := s.graphKeys.Seal(graphContentNamespace(ref), ref.Project, graphObjectBinding(ref, id, artifact.Digest), artifact.Body)
	if err != nil {
		return runtimeGraphObject{}, err
	}
	object := runtimeGraphObject{Digest: contentRef(sealed), KeyID: s.graphKeys.ActiveID(), Size: int64(len(sealed))}
	if err := s.graphBlobs.Put(ctx, graphBlobDirectory(ref), object.Digest, sealed); err != nil {
		return runtimeGraphObject{}, err
	}
	return object, nil
}

func (s *TenantStore) openGraphObject(ctx context.Context, ref storage.RuntimeRepositoryRef, row runtimeGraphSnapshot) ([]byte, error) {
	sealed, err := s.readGraphEnvelope(ctx, ref, row)
	if err != nil {
		return nil, err
	}
	return decryptGraphEnvelope(s.graphKeys, ref, row, sealed)
}

func (s *TenantStore) readGraphEnvelope(ctx context.Context, ref storage.RuntimeRepositoryRef, row runtimeGraphSnapshot) ([]byte, error) {
	file, err := s.graphBlobs.Open(ctx, graphBlobDirectory(ref), row.Object.Digest)
	if err != nil {
		return nil, err
	}
	sealed, err := io.ReadAll(io.LimitReader(file, row.Object.Size+1))
	if err := errors.Join(err, file.Close()); err != nil {
		return nil, err
	}
	if !validGraphEnvelope(row.Object, sealed) {
		return nil, ErrNodeIntegrity
	}
	return sealed, nil
}

func validGraphEnvelope(object runtimeGraphObject, sealed []byte) bool {
	id, err := storage.ContentEnvelopeKeyID(sealed)
	return err == nil && id == object.KeyID && int64(len(sealed)) == object.Size && contentRef(sealed) == object.Digest
}

func decryptGraphEnvelope(keys *storage.ContentKeyring, ref storage.RuntimeRepositoryRef, row runtimeGraphSnapshot, sealed []byte) ([]byte, error) {
	body, err := keys.Open(graphContentNamespace(ref), ref.Project, graphObjectBinding(ref, row.ID, row.ContentSHA256), sealed)
	if err != nil {
		return nil, err
	}
	if int64(len(body)) != row.ContentBytes || contentRef(body) != row.ContentSHA256 {
		clear(body)
		return nil, ErrNodeIntegrity
	}
	return body, nil
}

func graphKeyRecord(ref storage.RuntimeRepositoryRef) string {
	return graphKeyFamily + "/" + ref.Project
}

func (s *TenantStore) graphKeyTag(ref storage.RuntimeRepositoryRef, id string) ([]byte, error) {
	return s.graphKeys.VerificationTag(id, graphContentNamespace(ref)+":"+ref.Project)
}

func (s *TenantStore) verifyGraphKey(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, id string) error {
	tags, _, err := record[map[string][]byte](ctx, snap, graphKeyRecord(ref))
	if err != nil {
		return err
	}
	tag, err := s.graphKeyTag(ref, id)
	if err != nil || !hmac.Equal(tag, tags[id]) {
		return runtimeFault("CONFLICT", "The configured keyring cannot read the published graph objects.")
	}
	return nil
}

func (s *TenantStore) registerGraphKey(ctx context.Context, tx *runtimeMutation, ref storage.RuntimeRepositoryRef, id string) error {
	tags, found, err := record[map[string][]byte](ctx, tx.snapshot, graphKeyRecord(ref))
	if err != nil {
		return err
	}
	if found && len(tags) == 0 {
		return ErrNodeIntegrity
	}
	for key, tag := range tags {
		actual, err := s.graphKeyTag(ref, key)
		if err != nil || !hmac.Equal(actual, tag) {
			return runtimeFault("CONFLICT", "The configured keyring cannot read the published graph objects.")
		}
	}
	if _, exists := tags[id]; exists {
		return nil
	}
	tag, err := s.graphKeyTag(ref, id)
	if err != nil {
		return err
	}
	if tags == nil {
		tags = make(map[string][]byte)
	}
	tags[id] = tag
	return tx.put(graphKeyRecord(ref), tags)
}
