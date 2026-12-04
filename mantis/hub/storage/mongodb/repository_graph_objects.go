// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"io"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

const graphKeyCollection = "repository_graph_content_keys"

func (s *Store) requireGraphObjects() error {
	if s.graphBlobs == nil || s.contentKeys == nil {
		return fault("VALIDATION", "MongoDB graph storage requires a shared blob store and content keyring.")
	}
	return nil
}

func graphContentNamespace(project projectID) string {
	return "mantis-mongodb-graph/v1:" + project.Tenant
}

func graphBlobDirectory(repo repositoryID) string {
	return "repo_" + digestCredential(repo.Scope.Tenant+"\x00"+repo.Scope.Project+"\x00"+repo.Repo)
}

// lockGraphProject keeps maintenance out of a project's filesystem and MongoDB publication sequence.
func (s *Store) lockGraphProject(ctx context.Context, p projectID, exclusive bool) (io.Closer, error) {
	namespace := "project_" + digestCredential(p.Tenant+"\x00"+p.Project)
	guard, err := s.graphBlobs.TryLock(ctx, namespace, exclusive)
	if errors.Is(err, graphblob.ErrLockBusy) {
		return nil, fault("CONFLICT", "Graph storage is busy. Retry after the active graph operation finishes.")
	}
	if err != nil {
		return nil, probeError(ctx, "MongoDB graph storage lock could not be acquired")
	}
	return guard, nil
}

func graphObjectBinding(id graphSnapshotID, digest string) []byte {
	return []byte("graph-blob/v1\x00" + id.Repository.Repo + "\x00" + id.Snapshot + "\x00" + digest)
}

func (s *Store) putGraphBlob(ctx context.Context, id graphSnapshotID, artifact storage.RuntimeGraphArtifact) (graphObject, error) {
	project := id.Repository.Scope
	sealed, err := s.contentKeys.Seal(graphContentNamespace(project), project.Project, graphObjectBinding(id, artifact.Digest), artifact.Body)
	if err != nil {
		return graphObject{}, err
	}
	obj := graphObject{Digest: bytesDigest(sealed), Size: int64(len(sealed)), KeyID: s.contentKeys.ActiveID()}
	if err := s.graphBlobs.Put(ctx, graphBlobDirectory(id.Repository), obj.Digest, sealed); err != nil {
		return graphObject{}, errors.New("MongoDB graph artifact could not be durably staged")
	}
	return obj, nil
}

func (s *Store) readGraphEnvelope(ctx context.Context, snapshot graphSnapshotDocument) ([]byte, error) {
	obj := snapshot.Object
	file, err := s.graphBlobs.Open(ctx, graphBlobDirectory(snapshot.ID.Repository), obj.Digest)
	if err != nil {
		return nil, errors.New("MongoDB graph object is unavailable")
	}
	return readVerifiedGraphEnvelope(file, obj)
}

func readVerifiedGraphEnvelope(file io.ReadCloser, obj graphObject) ([]byte, error) {
	body, readErr := io.ReadAll(io.LimitReader(file, obj.Size+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, errors.New("MongoDB graph object could not be read")
	}
	keyID, err := storage.ContentEnvelopeKeyID(body)
	if err != nil || keyID != obj.KeyID || int64(len(body)) != obj.Size || bytesDigest(body) != obj.Digest {
		return nil, errors.New("MongoDB encrypted graph does not match its published envelope")
	}
	return body, nil
}

func (s *Store) verifyGraphKey(ctx context.Context, project projectID, key string, record bool) error {
	return s.verifyProjectContentKey(ctx, graphKeyCollection, graphContentNamespace(project), project, key, record)
}
