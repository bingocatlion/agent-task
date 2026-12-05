// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"
	"slices"

	"mantis.local/mantis/hub/storage"
)

const branchInventoryFamily = "repository-inventory"

func branchInventoryKey(ref storage.RuntimeRepositoryRef) string {
	return branchInventoryFamily + "/" + ref.Project + "/" + ref.RepositoryID
}

func validRuntimeRepositoryRef(ref storage.RuntimeRepositoryRef) bool {
	return validProject(ref.ProjectKey) && storage.ValidRuntimeIdentifier(ref.RepositoryID)
}

func requireRuntimeRepository(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef) error {
	_, found, err := readRuntimeRepository(ctx, snap, ref.Project, ref.RepositoryID)
	if err == nil && !found {
		return runtimeFault("NOT_FOUND", "Repository binding not found in the project.")
	}
	return err
}

func (s *TenantStore) openRuntimeRepositoryRead(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string) (
	_ Snapshot, _ storage.RuntimeActor, resultErr error,
) {
	if !validRuntimeRepositoryRef(ref) {
		return Snapshot{}, storage.RuntimeActor{}, runtimeFault("VALIDATION", "Supply a valid project and repository binding ID.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snap, err := s.OpenSnapshot(ctx, ref.Tenant)
	if err != nil {
		return Snapshot{}, storage.RuntimeActor{}, err
	}
	defer func() {
		if resultErr != nil {
			snap.finishSnapshotRead(ctx, &resultErr)
		}
	}()
	actor, _, err := runtimeActor(ctx, snap, ref.Project, credential)
	if err != nil {
		return Snapshot{}, storage.RuntimeActor{}, err
	}
	return snap, actor, nil
}

// ReadRuntimeBranchInventory reads the current observation and the caller's ref policy from one root.
func (s *TenantStore) ReadRuntimeBranchInventory(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string) (_ storage.RuntimeBranchInventory, resultErr error) {
	snap, actor, err := s.openRuntimeRepositoryRead(ctx, ref, credential)
	if err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if err := requireRuntimeRepository(ctx, snap, ref); err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	inventory, err := readRuntimeBranchInventory(ctx, snap, ref)
	if err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	access, err := readRuntimeRefAccess(ctx, snap, ref, actor)
	if err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	if access.restricted {
		inventory.Branches = slices.DeleteFunc(inventory.Branches, func(branch storage.RepositoryBranch) bool {
			return !access.allows(branch.Name)
		})
		if !access.allows(inventory.DefaultBranch) {
			inventory.DefaultBranch = ""
		}
	}
	return inventory, nil
}

// PublishRuntimeBranchInventory replaces the entire observation under its expected version.
func (s *TenantStore) PublishRuntimeBranchInventory(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, expected int64, defaultBranch string, branches []storage.RepositoryBranch) (storage.RuntimeBranchInventory, error) {
	return s.PublishRuntimeBranchObservation(ctx, ref, credential, storage.BranchInventoryCommand{
		ExpectedVersion: expected, DefaultBranch: defaultBranch, Branches: branches})
}

// PublishRuntimeBranchObservation keeps the branch observation, graph pointers and receipt in one root.
func (s *TenantStore) PublishRuntimeBranchObservation(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, in storage.BranchInventoryCommand) (storage.RuntimeBranchInventory, error) {
	var empty storage.RuntimeBranchInventory
	if !validRuntimeRepositoryRef(ref) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project and repository binding ID.")
	}
	cmd, err := in.Prepare(ref.RepositoryID)
	if err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	key := cmd.ReceiptKey(ref.Project)
	out, err := runRuntimeReceiptCommand(ctx, s, ref.Tenant, in.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.RuntimeBranchInventory, error) {
		project, err := ownerProject(ctx, tx.snapshot, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if err := requireRuntimeRepository(ctx, tx.snapshot, ref); err != nil {
			return empty, err
		}
		saved, found, err := storage.FindBranchInventoryReceipt(ctx, receipts, key, ref.RepositoryID, cmd.Fingerprint)
		if err != nil || found {
			return saved, err
		}
		current, err := readRuntimeBranchInventory(ctx, tx.snapshot, ref)
		if err != nil {
			return empty, err
		}
		if current.Version != cmd.ExpectedVersion {
			return empty, runtimeFault("VERSION_CONFLICT", "The inventory changed after collection began. Refresh and collect refs again.")
		}
		if cmd.ExpectedVersion == math.MaxInt64 {
			return empty, errors.New("ScyllaDB repository branch inventory version is exhausted")
		}
		at := tx.snapshot.observedTime()
		next := storage.RuntimeBranchInventory{Version: cmd.ExpectedVersion + 1, DefaultBranch: cmd.DefaultBranch, Branches: cmd.Branches, ObservedAt: &at}
		for _, prior := range current.Branches {
			if graphBranchHead(next, prior.Name) == "" {
				tx.changes = append(tx.changes, Mutation{Key: graphTargetKey(ref, prior.Name), Delete: true})
			}
		}
		if err := tx.put(branchInventoryKey(ref), next); err != nil || key.RequestID == "" {
			return next, err
		}
		if err := storage.SaveBranchInventoryReceipt(ctx, receipts, key, ref.RepositoryID, cmd.Fingerprint, next); err != nil {
			return empty, err
		}
		if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: "repository_branches_observed", At: at}); err != nil {
			return empty, err
		}
		return next, tx.put("project/"+project.ID, project)
	})
	if errors.Is(err, ErrCommitUnknown) {
		if in.RequestID != "" {
			return empty, runtimeFault("COMMIT_UNKNOWN", "Replay the original request with the same branch observation to reconcile the result.")
		}
		return empty, runtimeFault("COMMIT_UNKNOWN", "Read the current branch inventory before collecting refs again.")
	}
	return out, err
}

func readRuntimeBranchInventory(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef) (storage.RuntimeBranchInventory, error) {
	out, found, err := record[storage.RuntimeBranchInventory](ctx, snap, branchInventoryKey(ref))
	if err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	if !found {
		return storage.RuntimeBranchInventory{Branches: []storage.RepositoryBranch{}}, nil
	}
	if !validStoredBranchInventory(out) {
		return storage.RuntimeBranchInventory{}, ErrNodeIntegrity
	}
	return out, nil
}

func validStoredBranchInventory(in storage.RuntimeBranchInventory) bool {
	if in.Version < 1 || in.ObservedAt == nil || in.ObservedAt.IsZero() || in.Branches == nil {
		return false
	}
	hasDefault := in.DefaultBranch == ""
	for i, branch := range in.Branches {
		if !storage.ValidRepositoryBranch(branch.Name) || !storage.ValidRepositoryCommit(branch.Commit) ||
			(i > 0 && in.Branches[i-1].Name >= branch.Name) {
			return false
		}
		hasDefault = hasDefault || in.DefaultBranch == branch.Name
	}
	return hasDefault
}
