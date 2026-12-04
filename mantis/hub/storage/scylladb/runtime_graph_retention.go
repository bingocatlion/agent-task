// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

type GraphPruneInput struct {
	Operation string
	Before    time.Time
	Limit     int
	Apply     bool
}

type GraphPruneResult struct {
	Tenant         string    `json:"tenant"`
	Project        string    `json:"project"`
	Operation      string    `json:"operation,omitempty"`
	Root           string    `json:"root"`
	Revision       int64     `json:"revision"`
	Generation     int64     `json:"generation,omitempty"`
	Before         time.Time `json:"before"`
	ProtectedRoots int       `json:"protected_roots"`
	Candidates     int       `json:"candidates"`
	Removed        int       `json:"removed"`
	Applied        bool      `json:"applied"`
}

type graphPruneCandidate struct {
	directory string
	file      graphblob.Candidate
}

// PruneProjectGraphs compares objects against the current head and all captured roots.
// Apply also reserves a durable collection generation and excludes other graph users.
func (s *TenantStore) PruneProjectGraphs(ctx context.Context, key storage.ProjectKey, owner string, in GraphPruneInput) (_ GraphPruneResult, resultErr error) {
	var empty GraphPruneResult
	if !validProject(key) || in.Limit < 1 || in.Limit > maxCollectionBatch || (in.Apply && !storage.ValidRuntimeIdentifier(in.Operation)) {
		return empty, runtimeFault("VALIDATION", "Supply a project, a limit between 1 and 64 and an operation ID when applying graph retention.")
	}
	if err := s.requireGraphObjects(); err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	guard, err := s.lockGraphProject(ctx, key, in.Apply)
	if err != nil {
		return empty, err
	}
	defer func() { resultErr = errors.Join(resultErr, guard.Close()) }()
	if !in.Apply {
		return s.previewProjectGraphs(ctx, key, owner, in)
	}
	fence, err := s.beginProjectGraphPrune(ctx, key, owner, in)
	if fence.Generation != 0 {
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseClockMargin)
			defer cancel()
			resultErr = errors.Join(resultErr, s.endTenantCollection(cleanup, fence))
		}()
	}
	if err != nil {
		return empty, err
	}
	view, err := s.Read(ctx, key.Tenant)
	if err != nil {
		return empty, err
	}
	// The graph collection generation holds the head and prevents new pins.
	view.readScope = &snapshotReadScope{}
	return s.pruneProjectGraphFiles(ctx, view, key, owner, in, fence.Before, fence.Roots, fence.Generation)
}

func (s *TenantStore) beginProjectGraphPrune(ctx context.Context, key storage.ProjectKey, owner string, in GraphPruneInput) (TenantCollectionFence, error) {
	return s.beginProjectGraphMaintenance(ctx, key, owner, in, false)
}

func (s *TenantStore) beginProjectGraphMaintenance(ctx context.Context, key storage.ProjectKey, owner string, in GraphPruneInput, knowledge bool) (TenantCollectionFence, error) {
	var empty TenantCollectionFence
	state, err := s.tenantProtection(ctx, key.Tenant)
	if err != nil {
		return empty, err
	}
	if prior := state.Collection; prior != nil {
		if prior.ID != in.Operation || prior.GraphProject != key.Project || prior.GraphLimit != in.Limit || prior.Knowledge != knowledge ||
			(!in.Before.IsZero() && !prior.Before.Equal(in.Before.UTC().Truncate(time.Millisecond))) {
			return empty, ErrCollectionActive
		}
		view, err := s.Read(ctx, key.Tenant)
		if err != nil {
			return empty, err
		}
		view.readScope = &snapshotReadScope{}
		if _, err := ownerProject(ctx, view, key, owner); err != nil {
			return empty, err
		}
		if _, err := graphPruneWatermark(ctx, view, prior.Before); err != nil {
			return empty, err
		}
		return *prior, nil
	}
	before, err := s.authorizeGraphPrune(ctx, key, owner, in.Before)
	if err != nil {
		return empty, err
	}
	return s.beginTenantCollection(ctx, TenantCollectionFence{Tenant: key.Tenant, ID: in.Operation,
		Before: before, GraphProject: key.Project, GraphLimit: in.Limit, Knowledge: knowledge})
}

func (s *TenantStore) authorizeGraphPrune(ctx context.Context, key storage.ProjectKey, owner string, before time.Time) (_ time.Time, resultErr error) {
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return time.Time{}, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	if _, err := ownerProject(ctx, view, key, owner); err != nil {
		return time.Time{}, err
	}
	return graphPruneWatermark(ctx, view, before)
}

func (s *TenantStore) previewProjectGraphs(ctx context.Context, key storage.ProjectKey, owner string, in GraphPruneInput) (_ GraphPruneResult, resultErr error) {
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return GraphPruneResult{}, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	before, err := graphPruneWatermark(ctx, view, in.Before)
	if err != nil {
		return GraphPruneResult{}, err
	}
	state, err := s.tenantProtection(ctx, key.Tenant)
	if err != nil {
		return GraphPruneResult{}, err
	}
	return s.pruneProjectGraphFiles(ctx, view, key, owner, in, before, pinnedGraphRoots(state), 0)
}

func graphPruneWatermark(ctx context.Context, view Snapshot, before time.Time) (time.Time, error) {
	now, err := leaseTime(ctx, view)
	if err != nil {
		return time.Time{}, err
	}
	if before.IsZero() {
		before = now.Add(-24 * time.Hour)
	}
	if before.After(now.Add(-time.Hour)) {
		return time.Time{}, runtimeFault("VALIDATION", "The graph retention watermark must be at least one hour old.")
	}
	return before.UTC().Truncate(time.Millisecond), nil
}

func (s *TenantStore) pruneProjectGraphFiles(ctx context.Context, view Snapshot, key storage.ProjectKey, owner string, in GraphPruneInput,
	before time.Time, retained []string, generation int64) (GraphPruneResult, error) {
	var empty GraphPruneResult
	project, err := ownerProject(ctx, view, key, owner)
	if err != nil {
		return empty, err
	}
	refs, roots, err := projectGraphReferences(ctx, view, key, project, retained)
	if err != nil {
		return empty, err
	}
	candidates, err := s.graphPruneCandidates(ctx, refs, before, in.Limit)
	if err != nil {
		return empty, err
	}
	out := GraphPruneResult{Tenant: key.Tenant, Project: key.Project, Operation: in.Operation,
		Root: view.head.root, Revision: view.head.revision, Generation: generation, Before: before,
		ProtectedRoots: len(roots), Candidates: len(candidates), Applied: in.Apply}
	if !in.Apply {
		return out, nil
	}
	for _, entry := range candidates {
		removed, err := s.graphBlobs.RemoveCandidate(ctx, entry.directory, entry.file)
		if err != nil {
			return out, err
		}
		if removed {
			out.Removed++
		}
	}
	return out, nil
}

func pinnedGraphRoots(state tenantProtectionState) []string {
	var roots []string
	for _, pin := range state.Pins {
		if pin.Root != "" {
			roots = append(roots, pin.Root)
		}
	}
	return roots
}

func projectGraphReferences(ctx context.Context, view Snapshot, key storage.ProjectKey, project runtimeProject, retained []string) (map[string]map[string]bool, []string, error) {
	refs := make(map[string]map[string]bool)
	for _, id := range project.Repositories {
		if _, found, err := readRuntimeRepository(ctx, view, key.Project, id); err != nil || !found {
			return nil, nil, errors.Join(err, ErrNodeIntegrity)
		}
		refs[graphBlobDirectory(storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: id})] = make(map[string]bool)
	}
	roots := append(slices.Clone(retained), view.head.root)
	slices.Sort(roots)
	roots = slices.Compact(roots)
	if err := protectGraphReferences(ctx, view, key.Project, roots, refs); err != nil {
		return nil, nil, err
	}
	return refs, roots, nil
}

func protectGraphReferences(ctx context.Context, view Snapshot, project string, roots []string, refs map[string]map[string]bool) error {
	for _, root := range roots {
		if err := walkReachableNodes(ctx, root, view.readNodeBody, func(_ string, node treeNode, _ []byte) error {
			family, _, _ := strings.Cut(node.Key, "/")
			if family != graphSnapshotFamily {
				return nil
			}
			ref, err := decodeArchivedGraphRef(view.tenant, node)
			if err != nil {
				return err
			}
			if ref.Ref.Project != project {
				return nil
			}
			directory := graphBlobDirectory(ref.Ref)
			if refs[directory] == nil {
				refs[directory] = make(map[string]bool)
			}
			refs[directory][ref.Snapshot.Object.Digest] = true
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *TenantStore) graphPruneCandidates(ctx context.Context, refs map[string]map[string]bool, before time.Time, limit int) ([]graphPruneCandidate, error) {
	var out []graphPruneCandidate
	for _, directory := range slices.Sorted(maps.Keys(refs)) {
		files, err := s.graphBlobs.List(ctx, directory)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			if file.ModifiedAt().IsZero() {
				return nil, ErrNodeIntegrity
			}
			if file.ModifiedAt().Before(before) && !refs[directory][file.ContentDigest()] {
				out = append(out, graphPruneCandidate{directory: directory, file: file})
				if len(out) == limit {
					return out, nil
				}
			}
		}
	}
	return out, nil
}
