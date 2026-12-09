// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"mantis.local/mantis/hub/storage"
)

const tenantArchiveFormat = 1
const graphTenantArchiveFormat = 2
const packedTenantArchiveFormat = 3
const packedGraphTenantArchiveFormat = 4

func tenantArchiveVersion(packed, graphs bool) int {
	if packed {
		if graphs {
			return packedGraphTenantArchiveFormat
		}
		return packedTenantArchiveFormat
	}
	if graphs {
		return graphTenantArchiveFormat
	}
	return tenantArchiveFormat
}

var ErrTenantAlreadyInitialized = errors.New("ScyllaDB restore target tenant is already initialized")
var ErrGraphArchiveNeedsObjects = errors.New("ScyllaDB graph snapshots require an archive with the referenced graph objects")

type TenantArchiveNode struct {
	Ref  string `json:"ref"`
	Body []byte `json:"body"`
}

type TenantArchiveGraphObject struct {
	Project      string `json:"project"`
	RepositoryID string `json:"repository_id"`
	SnapshotID   string `json:"snapshot_id"`
	Envelope     []byte `json:"envelope"`
}

// TenantArchive carries one immutable graph for its original tenant identity.
type TenantArchive struct {
	FormatVersion  int                        `json:"format_version"`
	CatalogVersion int                        `json:"catalog_version"`
	Tenant         string                     `json:"tenant"`
	Revision       int64                      `json:"revision"`
	StorageEpoch   int64                      `json:"storage_epoch"`
	CommittedAt    time.Time                  `json:"committed_at"`
	Root           string                     `json:"root"`
	ManifestSHA256 string                     `json:"manifest_sha256"`
	Nodes          []TenantArchiveNode        `json:"nodes"`
	GraphObjects   []TenantArchiveGraphObject `json:"graph_objects,omitempty"`
}

func (a TenantArchive) hasPackedRoot() bool {
	return a.FormatVersion == packedTenantArchiveFormat || a.FormatVersion == packedGraphTenantArchiveFormat
}

func (a TenantArchive) hasGraphObjects() bool {
	return a.FormatVersion == graphTenantArchiveFormat || a.FormatVersion == packedGraphTenantArchiveFormat
}

// ExportTenantArchive validates and copies the graph of this snapshot even if the head advances.
func (s Snapshot) ExportTenantArchive(ctx context.Context) (_ TenantArchive, resultErr error) {
	if s.store == nil || s.head.revision == 0 {
		return TenantArchive{}, errors.New("ScyllaDB archive requires a published tenant snapshot")
	}
	leave, err := s.protectSnapshotRead(ctx, TenantPinBackup, &resultErr)
	if err != nil {
		return TenantArchive{}, err
	}
	defer leave()
	archive := TenantArchive{FormatVersion: tenantArchiveVersion(s.head.packed, false), CatalogVersion: catalogVersion, Tenant: s.tenant, Revision: s.head.revision,
		StorageEpoch: s.head.epoch, CommittedAt: s.head.committedAt.UTC(), Root: s.head.root, Nodes: []TenantArchiveNode{}}
	var graphs archiveGraphs
	if err := walkReachableNodes(ctx, s.head.root, s.readNodeBody, func(ref string, node treeNode, body []byte) error {
		if err := graphs.observe(s.tenant, node); err != nil {
			return err
		}
		archive.Nodes = append(archive.Nodes, TenantArchiveNode{Ref: ref, Body: bytes.Clone(body)})
		return nil
	}); err != nil {
		return TenantArchive{}, err
	}
	if len(graphs.Refs) != 0 {
		objects, err := s.store.archiveGraphObjects(ctx, graphs)
		if err != nil {
			return TenantArchive{}, err
		}
		archive.FormatVersion, archive.GraphObjects = tenantArchiveVersion(s.head.packed, true), objects
	}
	digest, err := archive.manifestDigest()
	if err != nil {
		return TenantArchive{}, err
	}
	archive.ManifestSHA256 = digest
	return archive, nil
}

type verifiedTenantArchive struct {
	nodes   map[string][]byte
	graphs  archiveGraphs
	objects []TenantArchiveGraphObject
}

func (a TenantArchive) verifyContents(ctx context.Context) (verifiedTenantArchive, error) {
	var empty verifiedTenantArchive
	if (a.FormatVersion < tenantArchiveFormat || a.FormatVersion > packedGraphTenantArchiveFormat) ||
		(a.CatalogVersion < 1 || a.CatalogVersion > catalogVersion) || !storage.ValidRuntimeIdentifier(a.Tenant) ||
		a.Revision <= 0 || a.Revision == math.MaxInt64 || a.StorageEpoch <= 0 || a.StorageEpoch == math.MaxInt64 ||
		a.CommittedAt.IsZero() {
		return empty, errors.New("ScyllaDB tenant archive header is invalid")
	}
	digest, err := a.manifestDigest()
	if err != nil || digest != a.ManifestSHA256 {
		return empty, ErrNodeIntegrity
	}
	nodes := make(map[string][]byte, len(a.Nodes))
	for _, node := range a.Nodes {
		if _, exists := nodes[node.Ref]; exists || !validNodeRef(node.Ref) {
			return empty, ErrNodeIntegrity
		}
		nodes[node.Ref] = bytes.Clone(node.Body)
	}
	reachable := 0
	var graphs archiveGraphs
	err = walkReachableNodes(ctx, a.Root, func(_ context.Context, ref string) ([]byte, error) {
		body, exists := nodes[ref]
		if !exists {
			return nil, ErrNodeIntegrity
		}
		return body, nil
	}, func(_ string, node treeNode, _ []byte) error {
		reachable++
		if !a.hasPackedRoot() && node.Branch == nil && packedTaskRecord(node.Key, node.Value) {
			return ErrNodeIntegrity
		}
		return graphs.observe(a.Tenant, node)
	})
	if err != nil {
		return empty, err
	}
	if reachable != len(nodes) {
		return empty, ErrNodeIntegrity
	}
	objects, err := graphs.verifyObjects(ctx, a)
	if err != nil {
		return empty, err
	}
	return verifiedTenantArchive{nodes: nodes, graphs: graphs, objects: objects}, nil
}

func (a TenantArchive) manifestDigest() (string, error) {
	// The root commits to the verified nodes and the expected graph envelope digests.
	a.ManifestSHA256, a.Nodes, a.GraphObjects = "", nil, nil
	a.CommittedAt = a.CommittedAt.UTC()
	raw, err := json.Marshal(a)
	if err != nil {
		return "", err
	}
	return contentRef(raw), nil
}

// RestoreTenantArchive publishes an independently verified graph to an unused tenant.
// Repeating an already published restore returns the same head.
func (s *TenantStore) RestoreTenantArchive(ctx context.Context, archive TenantArchive) (_ Snapshot, resultErr error) {
	image, err := archive.verifyContents(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	current, err := s.Read(ctx, archive.Tenant)
	if err != nil {
		return Snapshot{}, err
	}
	next := tenantHead{revision: archive.Revision + 1, epoch: archive.StorageEpoch + 1, root: archive.Root,
		packed: archive.hasPackedRoot() || current.head.packed}
	replayed := current.head.revision == next.revision && current.head.root == next.root && current.head.epoch >= next.epoch &&
		current.head.packed == next.packed
	if !replayed && (current.head.revision != 0 || current.head.epoch == math.MaxInt64) {
		return Snapshot{}, ErrTenantAlreadyInitialized
	}
	var pin TenantPin
	if !replayed {
		next.epoch = max(next.epoch, current.head.epoch+1)
		now, err := leaseTime(ctx, current)
		if err != nil {
			return Snapshot{}, err
		}
		if archive.CommittedAt.After(now.Add(leaseClockSkew)) {
			return Snapshot{}, runtimeFault("CLOCK_UNSAFE", "The restore clock is behind the archived tenant head.")
		}
		if archive.CommittedAt.After(now) {
			now = archive.CommittedAt
		}
		next.committedAt = now.UTC().Truncate(time.Millisecond)
		pin, err = s.holdTenantWrite(ctx, archive.Tenant)
		if err != nil {
			return Snapshot{}, err
		}
		defer s.finishTenantPin(ctx, pin, &resultErr)
	}
	if len(image.objects) != 0 {
		closeLocks, err := s.restoreArchiveGraphObjects(ctx, image.graphs, image.objects)
		if err != nil {
			return Snapshot{}, err
		}
		defer func() { resultErr = errors.Join(resultErr, closeLocks()) }()
	}
	if replayed {
		return current, nil
	}
	tree := nodeTree{snapshot: current, staged: image.nodes}
	if err := tree.persist(ctx, next.root); err != nil {
		return Snapshot{}, err
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	if err := s.prepareTenantPublication(ctx, pin, current.head, next); err != nil {
		return Snapshot{}, err
	}
	applied, commitErr := s.db.compareHead(ctx, archive.Tenant, current.head, next)
	if commitErr == nil && applied {
		current.head = next
		return current, nil
	}
	observed, readErr := s.Read(ctx, archive.Tenant)
	if readErr == nil && sameTenantHeadPosition(observed.head, next) {
		return observed, nil
	}
	if commitErr != nil {
		return Snapshot{}, errors.Join(ErrCommitUnknown, commitErr, readErr)
	}
	return Snapshot{}, ErrHeadChanged
}

func sameTenantHeadPosition(head, expected tenantHead) bool {
	return head.revision == expected.revision && head.epoch == expected.epoch && head.root == expected.root
}
