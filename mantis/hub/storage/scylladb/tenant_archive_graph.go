// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/hmac"
	"errors"
	"io"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

type archivedGraphRef struct {
	Ref      storage.RuntimeRepositoryRef
	Snapshot runtimeGraphSnapshot
}

type archiveGraphs struct {
	Refs []archivedGraphRef
	Tags map[string]map[string][]byte
}

func (g *archiveGraphs) observe(tenant string, node treeNode) error {
	family, coordinate, _ := strings.Cut(node.Key, "/")
	switch family {
	case graphSnapshotFamily:
		ref, err := decodeArchivedGraphRef(tenant, node)
		if err != nil {
			return err
		}
		g.Refs = append(g.Refs, ref)
	case graphKeyFamily:
		tags, err := decodeArchiveValue[map[string][]byte](node.Value)
		if err != nil || !storage.ValidRuntimeIdentifier(coordinate) || len(tags) == 0 {
			return ErrNodeIntegrity
		}
		if g.Tags == nil {
			g.Tags = make(map[string]map[string][]byte)
		}
		g.Tags[coordinate] = tags
	}
	return nil
}

func decodeArchivedGraphRef(tenant string, node treeNode) (archivedGraphRef, error) {
	_, coordinate, _ := strings.Cut(node.Key, "/")
	project, rest, _ := strings.Cut(coordinate, "/")
	repository, id, _ := strings.Cut(rest, "/")
	ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: project}, RepositoryID: repository}
	row, err := decodeArchiveValue[runtimeGraphSnapshot](node.Value)
	if err != nil || !validRuntimeRepositoryRef(ref) || node.Key != graphSnapshotKey(ref, id) || !validGraphSnapshot(ref, row, id) {
		return archivedGraphRef{}, ErrNodeIntegrity
	}
	return archivedGraphRef{Ref: ref, Snapshot: row}, nil
}

func (r archivedGraphRef) key() string {
	return graphSnapshotKey(r.Ref, r.Snapshot.ID)
}

// verifyObjects matches the complete ciphertext set against the authoritative trie.
func (g archiveGraphs) verifyObjects(ctx context.Context, archive TenantArchive) ([]TenantArchiveGraphObject, error) {
	if len(g.Refs) == 0 && len(archive.GraphObjects) == 0 && archive.FormatVersion == tenantArchiveFormat {
		return nil, nil
	}
	if archive.FormatVersion != graphTenantArchiveFormat || len(g.Refs) == 0 || len(g.Refs) != len(archive.GraphObjects) {
		return nil, ErrNodeIntegrity
	}
	byKey := make(map[string]TenantArchiveGraphObject, len(archive.GraphObjects))
	for _, object := range archive.GraphObjects {
		ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Project: object.Project}, RepositoryID: object.RepositoryID}
		if !storage.ValidRuntimeIdentifier(ref.Project) || !storage.ValidRuntimeIdentifier(ref.RepositoryID) ||
			!storage.ValidRuntimeIdentifier(object.SnapshotID) {
			return nil, ErrNodeIntegrity
		}
		key := graphSnapshotKey(ref, object.SnapshotID)
		if _, found := byKey[key]; found {
			return nil, ErrNodeIntegrity
		}
		byKey[key] = object
	}
	ordered := make([]TenantArchiveGraphObject, 0, len(g.Refs))
	for _, ref := range g.Refs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		object, found := byKey[ref.key()]
		if !found || len(g.Tags[ref.Ref.Project][ref.Snapshot.Object.KeyID]) != 32 ||
			!validGraphEnvelope(ref.Snapshot.Object, object.Envelope) {
			return nil, ErrNodeIntegrity
		}
		ordered = append(ordered, object)
	}
	return ordered, nil
}

func (s *TenantStore) archiveGraphObjects(ctx context.Context, graphs archiveGraphs) (_ []TenantArchiveGraphObject, resultErr error) {
	if len(graphs.Refs) == 0 {
		return nil, nil
	}
	if err := s.requireGraphObjects(); err != nil {
		return nil, errors.Join(ErrGraphArchiveNeedsObjects, err)
	}
	closeLocks, err := s.lockArchiveGraphProjects(ctx, graphs.Refs)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, closeLocks()) }()
	objects := make([]TenantArchiveGraphObject, 0, len(graphs.Refs))
	for _, ref := range graphs.Refs {
		if err := verifyArchiveGraphKey(s.graphKeys, graphs, ref); err != nil {
			return nil, err
		}
		envelope, err := s.readGraphEnvelope(ctx, ref.Ref, ref.Snapshot)
		if err != nil {
			return nil, err
		}
		body, err := decryptGraphEnvelope(s.graphKeys, ref.Ref, ref.Snapshot, envelope)
		if err != nil {
			return nil, err
		}
		clear(body)
		objects = append(objects, TenantArchiveGraphObject{
			Project: ref.Ref.Project, RepositoryID: ref.Ref.RepositoryID, SnapshotID: ref.Snapshot.ID, Envelope: envelope,
		})
	}
	return objects, nil
}

func verifyArchiveGraphKey(keys *storage.ContentKeyring, graphs archiveGraphs, ref archivedGraphRef) error {
	id := ref.Snapshot.Object.KeyID
	tag, err := keys.VerificationTag(id, graphContentNamespace(ref.Ref)+":"+ref.Ref.Project)
	if err != nil || !hmac.Equal(tag, graphs.Tags[ref.Ref.Project][id]) {
		return runtimeFault("CONFLICT", "The configured keyring cannot verify the archived graph objects.")
	}
	return nil
}

// restoreArchiveGraphObjects verifies every graph before staging files and keeps the
// project locks until the caller finishes publishing the corresponding tenant root.
func (s *TenantStore) restoreArchiveGraphObjects(ctx context.Context, graphs archiveGraphs, objects []TenantArchiveGraphObject) (func() error, error) {
	if err := s.requireGraphObjects(); err != nil {
		return nil, errors.Join(ErrGraphArchiveNeedsObjects, err)
	}
	for i, ref := range graphs.Refs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := verifyArchiveGraphKey(s.graphKeys, graphs, ref); err != nil {
			return nil, err
		}
		body, err := decryptGraphEnvelope(s.graphKeys, ref.Ref, ref.Snapshot, objects[i].Envelope)
		if err != nil {
			return nil, err
		}
		clear(body)
	}
	closeLocks, err := s.lockArchiveGraphProjects(ctx, graphs.Refs)
	if err != nil {
		return nil, err
	}
	for i, ref := range graphs.Refs {
		if err := s.graphBlobs.Put(ctx, graphBlobDirectory(ref.Ref), ref.Snapshot.Object.Digest, objects[i].Envelope); err != nil {
			return nil, errors.Join(err, closeLocks())
		}
	}
	return closeLocks, nil
}

func (s *TenantStore) lockArchiveGraphProjects(ctx context.Context, refs []archivedGraphRef) (func() error, error) {
	projects := make(map[string]storage.RuntimeRepositoryRef)
	for _, ref := range refs {
		projects[ref.Ref.Project] = ref.Ref
	}
	names := make([]string, 0, len(projects))
	for name := range projects {
		names = append(names, name)
	}
	slices.Sort(names)
	var locks []io.Closer
	closeLocks := func() error {
		var result error
		for i := len(locks) - 1; i >= 0; i-- {
			result = errors.Join(result, locks[i].Close())
		}
		return result
	}
	for _, name := range names {
		guard, err := s.lockGraphUse(ctx, projects[name])
		if err != nil {
			return nil, errors.Join(err, closeLocks())
		}
		locks = append(locks, guard)
	}
	return closeLocks, nil
}
