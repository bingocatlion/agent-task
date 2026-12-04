// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) runtimeRepositoryRef(actor Actor, ref RepositoryRef) (storage.RuntimeRepositoryRef, error) {
	if err := projectAccess(actor, ref.Project); err != nil {
		return storage.RuntimeRepositoryRef{}, err
	}
	if !validID(ref.RepositoryID) {
		return storage.RuntimeRepositoryRef{}, fault("VALIDATION", "A repository binding ID is required.")
	}
	return storage.RuntimeRepositoryRef{ProjectKey: s.projectKey(ref.Project), RepositoryID: ref.RepositoryID}, nil
}

func (s *PostgresRuntime) ListRepositoryBranches(ctx context.Context, actor Actor, ref RepositoryRef) (BranchInventory, error) {
	key, err := s.runtimeRepositoryRef(actor, ref)
	if err != nil {
		return BranchInventory{}, err
	}
	row, err := s.schema.ReadRuntimeBranchInventory(ctx, key, actor.runtimeCredential)
	return runtimeBranchInventory(ref, row), err
}

func (s *PostgresRuntime) SyncRepositoryBranches(ctx context.Context, actor Actor, in BranchObservation) (BranchInventory, error) {
	if err := ownerOnly(actor); err != nil {
		return BranchInventory{}, err
	}
	key, err := s.runtimeRepositoryRef(actor, in.RepositoryRef)
	if err != nil {
		return BranchInventory{}, err
	}
	row, err := s.schema.PublishRuntimeBranchObservation(ctx, key, actor.runtimeCredential, in.command())
	return runtimeBranchInventory(in.RepositoryRef, row), err
}

func runtimeBranchInventory(ref RepositoryRef, row storage.RuntimeBranchInventory) BranchInventory {
	return BranchInventory{RepositoryRef: ref, Version: row.Version, DefaultBranch: row.DefaultBranch, Branches: row.Branches, ObservedAt: row.ObservedAt}
}

func (s *PostgresRuntime) RepositoryRefAccess(ctx context.Context, actor Actor, ref RepositoryRef) (RefAccessPolicy, error) {
	if err := ownerOnly(actor); err != nil {
		return RefAccessPolicy{}, err
	}
	key, err := s.runtimeRepositoryRef(actor, ref)
	if err != nil {
		return RefAccessPolicy{}, err
	}
	row, err := s.schema.ReadRuntimeRefPolicy(ctx, key, actor.runtimeCredential)
	return runtimeRefAccessPolicy(ref, row), err
}

func (s *PostgresRuntime) ReplaceRepositoryRefAccess(ctx context.Context, actor Actor, in RefAccessInput) (RefAccessPolicy, error) {
	if err := ownerOnly(actor); err != nil {
		return RefAccessPolicy{}, err
	}
	key, err := s.runtimeRepositoryRef(actor, in.RepositoryRef)
	if err != nil {
		return RefAccessPolicy{}, err
	}
	row, err := s.schema.ApplyRuntimeRefPolicy(ctx, key, actor.runtimeCredential, in.command())
	return runtimeRefAccessPolicy(in.RepositoryRef, row), err
}
