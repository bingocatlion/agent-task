// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func (a runtimeRefAccess) allowsSnapshot(row runtimeGraphSnapshot) bool {
	return !a.restricted || slices.ContainsFunc(row.Sources, a.allows)
}

// RuntimeGraphStatus resolves the current default, a named branch, or an exact historical commit.
func (s *TenantStore) RuntimeGraphStatus(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, branch, commit string) (_ storage.GraphStatus, resultErr error) {
	if (branch != "" && commit != "") || (branch != "" && !storage.ValidRepositoryBranch(branch)) ||
		(commit != "" && !storage.ValidRepositoryCommit(commit)) {
		return storage.GraphStatus{}, runtimeFault("VALIDATION", "Select a valid branch or a full Git commit ID.")
	}
	snap, actor, err := s.openRuntimeRepositoryRead(ctx, ref, credential)
	if err != nil {
		return storage.GraphStatus{}, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if err := requireRuntimeRepository(ctx, snap, ref); err != nil {
		return storage.GraphStatus{}, err
	}
	access, err := readRuntimeRefAccess(ctx, snap, ref, actor)
	if err != nil {
		return storage.GraphStatus{}, err
	}
	if commit != "" {
		return runtimeCommitGraphStatus(ctx, snap, ref, commit, access)
	}
	return runtimeBranchGraphStatus(ctx, snap, ref, branch, access)
}

func runtimeBranchGraphStatus(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, branch string, access runtimeRefAccess) (storage.GraphStatus, error) {
	var empty storage.GraphStatus
	inventory, err := readRuntimeBranchInventory(ctx, snap, ref)
	if err != nil {
		return empty, err
	}
	if branch == "" {
		branch = inventory.DefaultBranch
	}
	out := storage.GraphStatus{RepositoryRef: graphRepositoryRef(ref), Branch: branch, InventoryVersion: inventory.Version, State: "pending"}
	if branch == "" {
		out.State = "no_default"
		if inventory.Version == 0 {
			out.State = "unobserved"
		}
		return out, nil
	}
	if !access.allows(branch) {
		return empty, graphRefDenied()
	}
	out.RemoteHead = graphBranchHead(inventory, branch)
	if out.RemoteHead == "" {
		return empty, runtimeFault("NOT_FOUND", "Branch not found in the current inventory.")
	}
	target, err := readGraphTargetRecord(ctx, snap, ref, branch)
	if err != nil || target.Desired == "" {
		return out, err
	}
	build, err := graphTargetBuild(ctx, snap, ref, target)
	if err != nil {
		return empty, err
	}
	if build.Commit == out.RemoteHead && (build.State != "ready" || target.Current == build.SnapshotID) {
		out.State, out.FailureCode = build.State, build.FailureCode
	}
	if target.Current != "" {
		row, found, err := readRuntimeGraphSnapshot(ctx, snap, ref, target.Current)
		if err != nil {
			return empty, err
		}
		if !found || !slices.Contains(row.Sources, branch) {
			return empty, ErrNodeIntegrity
		}
		out.Snapshot = &row.GraphSnapshot
		out.Stale = row.Commit != out.RemoteHead || row.Profile != build.Profile
	}
	return out, nil
}

func runtimeCommitGraphStatus(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, commit string, access runtimeRefAccess) (storage.GraphStatus, error) {
	out := storage.GraphStatus{RepositoryRef: graphRepositoryRef(ref), State: "not_indexed"}
	if access.restricted && len(access.branches) == 0 {
		return out, nil
	}
	ids, _, err := record[[]string](ctx, snap, graphCommitKey(ref, commit))
	if err != nil {
		return storage.GraphStatus{}, err
	}
	for i, id := range ids {
		if !storage.ValidRuntimeIdentifier(id) || (i > 0 && ids[i-1] >= id) {
			return storage.GraphStatus{}, ErrNodeIntegrity
		}
		row, found, err := readRuntimeGraphSnapshot(ctx, snap, ref, id)
		if err != nil {
			return storage.GraphStatus{}, err
		}
		if !found || row.Commit != commit {
			return storage.GraphStatus{}, ErrNodeIntegrity
		}
		if !access.allowsSnapshot(row) {
			continue
		}
		current := out.Snapshot
		if current == nil || row.CreatedAt.After(current.CreatedAt) || (row.CreatedAt.Equal(current.CreatedAt) && row.ID > current.ID) {
			out.Snapshot, out.State = &row.GraphSnapshot, "ready"
		}
	}
	return out, nil
}

func graphRefDenied() error {
	return runtimeFault("FORBIDDEN", "This Agent does not have access to the requested Git ref or graph snapshot.")
}

// CheckRuntimeGraphAccess rechecks the current authority and immutable snapshot coordinates.
func (s *TenantStore) CheckRuntimeGraphAccess(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, status storage.GraphStatus) error {
	_, err := s.authorizedGraphSnapshot(ctx, ref, credential, status, false)
	return err
}

func (s *TenantStore) authorizedGraphSnapshot(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, status storage.GraphStatus,
	verifyKey bool) (_ runtimeGraphSnapshot, resultErr error) {
	var empty runtimeGraphSnapshot
	if status.Snapshot == nil || status.RepositoryRef != graphRepositoryRef(ref) || !storage.ValidRuntimeIdentifier(status.Snapshot.ID) ||
		(status.Branch != "" && !storage.ValidRepositoryBranch(status.Branch)) {
		return empty, runtimeFault("VALIDATION", "Select an existing repository graph snapshot.")
	}
	snap, actor, err := s.openRuntimeRepositoryRead(ctx, ref, credential)
	if err != nil {
		return empty, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if err := requireRuntimeRepository(ctx, snap, ref); err != nil {
		return empty, err
	}
	access, err := readRuntimeRefAccess(ctx, snap, ref, actor)
	if err != nil {
		return empty, err
	}
	if status.Branch != "" {
		if !access.allows(status.Branch) {
			return empty, graphRefDenied()
		}
		inventory, err := readRuntimeBranchInventory(ctx, snap, ref)
		if err != nil {
			return empty, err
		}
		if graphBranchHead(inventory, status.Branch) == "" {
			return empty, graphRefDenied()
		}
	}
	row, found, err := readRuntimeGraphSnapshot(ctx, snap, ref, status.Snapshot.ID)
	if err != nil {
		return empty, err
	}
	if !found {
		if access.restricted {
			return empty, graphRefDenied()
		}
		return empty, runtimeFault("NOT_FOUND", "The selected graph snapshot is no longer available.")
	}
	if (status.Branch != "" && !slices.Contains(row.Sources, status.Branch)) || !access.allowsSnapshot(row) {
		return empty, graphRefDenied()
	}
	if row.Commit != status.Snapshot.Commit || row.Profile != status.Snapshot.Profile || row.ContentSHA256 != status.Snapshot.ContentSHA256 {
		return empty, runtimeFault("CONFLICT", "The selected graph snapshot no longer matches its published metadata.")
	}
	if verifyKey {
		if err := s.verifyGraphKey(ctx, snap, ref, row.Object.KeyID); err != nil {
			return empty, err
		}
	}
	return row, nil
}

// RuntimeGraphArtifact verifies the artifact and rechecks current authorization before releasing bytes.
func (s *TenantStore) RuntimeGraphArtifact(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string,
	status storage.GraphStatus) (_ []byte, resultErr error) {
	if err := s.requireGraphObjects(); err != nil {
		return nil, err
	}
	row, err := s.authorizedGraphSnapshot(ctx, ref, credential, status, true)
	if err != nil {
		return nil, err
	}
	guard, err := s.lockGraphUse(ctx, ref)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, guard.Close()) }()
	body, err := s.openGraphObject(ctx, ref, row)
	if err != nil {
		return nil, err
	}
	if err := s.CheckRuntimeGraphAccess(ctx, ref, credential, status); err != nil {
		clear(body)
		return nil, err
	}
	return body, nil
}
