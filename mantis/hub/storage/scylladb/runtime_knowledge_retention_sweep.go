// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func (s *TenantStore) sweepKnowledgeRetention(ctx context.Context, key storage.ProjectKey, owner string,
	work knowledgeRetentionWork,
) (_ int, resultErr error) {
	if err := s.requireGraphObjects(); err != nil {
		return 0, err
	}
	blobs, ok := s.graphBlobs.(graphblob.JournalStore)
	if !ok {
		return 0, runtimeFault("VALIDATION", "The graph blob store does not support resumable retention.")
	}
	input := GraphPruneInput{Operation: work.Operation, Before: work.Before, Limit: work.Limit, Apply: true}
	fence, err := s.beginProjectGraphMaintenance(ctx, key, owner, input, true)
	if fence.Generation != 0 {
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseClockMargin)
			defer cancel()
			resultErr = errors.Join(resultErr, s.endTenantCollection(cleanup, fence))
		}()
	}
	if err != nil {
		return 0, err
	}
	view, err := s.Read(ctx, key.Tenant)
	if err != nil {
		return 0, err
	}
	view.readScope = &snapshotReadScope{}
	project, err := ownerProject(ctx, view, key, owner)
	if err != nil {
		return 0, err
	}
	refs, _, err := projectGraphReferences(ctx, view, key, project, fence.Roots)
	if err != nil {
		return 0, err
	}
	return sweepReservedGraphs(ctx, blobs, refs, work)
}

func sweepReservedGraphs(ctx context.Context, blobs graphblob.JournalStore, refs map[string]map[string]bool, work knowledgeRetentionWork) (int, error) {
	byDirectory := make(map[string][]reservedGraphObject)
	for _, target := range work.Graphs {
		if referenced, present := refs[target.Directory]; present && !referenced[target.Digest] {
			byDirectory[target.Directory] = append(byDirectory[target.Directory], target)
		}
	}
	retired := 0
	for dir, targets := range byDirectory {
		count, err := sweepReservedDirectory(ctx, blobs, dir, targets, work.Before)
		if err != nil {
			return 0, err
		}
		retired += count
	}
	return retired, nil
}

func sweepReservedDirectory(ctx context.Context, blobs graphblob.JournalStore, directory string, targets []reservedGraphObject, cutoff time.Time) (int, error) {
	current, err := blobs.List(ctx, directory)
	if err != nil {
		return 0, err
	}
	byName := make(map[string]graphblob.JournalCandidate, len(current))
	for _, file := range current {
		candidate, ok := file.(graphblob.JournalCandidate)
		if !ok || byName[candidate.RetentionName()] != nil {
			return 0, ErrNodeIntegrity
		}
		byName[candidate.RetentionName()] = candidate
	}
	retired := 0
	for _, target := range targets {
		candidate := byName[target.Name]
		if candidate == nil {
			// The previous process may have removed this exact reserved object before recording its receipt.
			retired++
			continue
		}
		if candidate.ContentDigest() != target.Digest || candidate.RetentionSize() != target.Size ||
			!candidate.ModifiedAt().Equal(target.Modified) || !candidate.ModifiedAt().Before(cutoff) {
			continue
		}
		removed, err := blobs.RemoveCandidate(ctx, directory, candidate)
		if err != nil {
			return 0, err
		}
		if removed {
			retired++
		}
	}
	if retired != 0 {
		if err := blobs.SyncRepository(ctx, directory); err != nil {
			return 0, err
		}
	}
	return retired, nil
}

// Recover a stranded graph fence before the Owner can open a transport snapshot.
// The exclusive graph lock proves that no process is using the fenced view.
func (s *TenantStore) recoverKnowledgeRetentionFence(ctx context.Context, tenant, bearer string) (resultErr error) {
	state, err := s.tenantProtection(ctx, tenant)
	if err != nil {
		return err
	}
	fence := state.Collection
	if fence == nil {
		return nil
	}
	if !fence.Knowledge || s.graphBlobs == nil {
		return ErrCollectionActive
	}
	key := storage.ProjectKey{Tenant: tenant, Project: fence.GraphProject}
	guard, err := s.lockGraphProject(ctx, key, true)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, guard.Close()) }()
	state, err = s.tenantProtection(ctx, tenant)
	if err != nil || state.Collection == nil {
		return err
	}
	if !sameTenantCollection(*fence, state.Collection) {
		return ErrCollectionActive
	}
	view, err := s.Read(ctx, tenant)
	if err != nil {
		return err
	}
	view.readScope = &snapshotReadScope{}
	if _, err := ownerProject(ctx, view, key, bearer); err != nil {
		return err
	}
	work, found, err := record[knowledgeRetentionWork](ctx, view, knowledgeRetentionKey(key.Project))
	if err != nil {
		return err
	}
	if !found || !work.valid() || work.Operation != fence.ID || work.Limit != fence.GraphLimit || !work.Before.Equal(fence.Before) {
		return ErrNodeIntegrity
	}
	return s.endTenantCollection(ctx, *fence)
}
