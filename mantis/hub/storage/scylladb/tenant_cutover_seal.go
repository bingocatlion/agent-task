// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"
	"strings"

	"mantis.local/mantis/hub/storage"
)

var (
	ErrTenantSourceSealed     = errors.New("ScyllaDB tenant source is sealed for cutover")
	ErrCutoverArchiveMismatch = errors.New("ScyllaDB frozen head does not match the staged archive")
	errCutoverHasGraphObjects = errors.New("the frozen root includes a graph snapshot")
)

// SealTenantCutoverByID seals the exact generation supplied by the operator.
func (s *TenantStore) SealTenantCutoverByID(ctx context.Context, tenant, id string, generation int64, target storage.ScyllaCutoverTarget) (storage.ScyllaCutoverSeal, error) {
	return s.SealTenantCutover(ctx, TenantPin{Tenant: tenant, ID: id, Generation: generation, Kind: tenantPinWriteFreeze}, target)
}

// SealTenantCutover replaces the thawable freeze with a durable source seal.
// The caller must obtain target from the destination's verified staging record.
func (s *TenantStore) SealTenantCutover(ctx context.Context, freeze TenantPin, target storage.ScyllaCutoverTarget) (storage.ScyllaCutoverSeal, error) {
	var empty storage.ScyllaCutoverSeal
	if !validTenantWriteFreeze(freeze) {
		return empty, ErrTenantWriteFreezeLost
	}
	if !validScyllaCutoverTarget(target) || target.Tenant != freeze.Tenant {
		return empty, ErrCutoverArchiveMismatch
	}
	return changeTenantProtection(ctx, s, freeze.Tenant, func(state *tenantProtectionState) (storage.ScyllaCutoverSeal, bool, error) {
		if seal := state.SourceSeal; seal != nil {
			if seal.Target != target || seal.Operation != freeze.ID || seal.FreezeGeneration != freeze.Generation {
				return empty, false, ErrTenantSourceSealed
			}
			return *seal, false, nil
		}
		if state.Pins[freeze.ID] != freeze {
			return empty, false, ErrTenantWriteFreezeLost
		}
		snapshot, err := s.Read(ctx, freeze.Tenant)
		if err != nil {
			return empty, false, err
		}
		if err := verifyCutoverArchiveHead(ctx, snapshot, target); err != nil {
			return empty, false, err
		}
		at, err := leaseTime(ctx, snapshot)
		if err != nil {
			return empty, false, err
		}
		seal := storage.ScyllaCutoverSeal{Target: target, Operation: freeze.ID, FreezeGeneration: freeze.Generation,
			SealGeneration: state.Revision + 1, SealedAt: at.UTC()}
		state.Pins[freeze.ID] = TenantPin{Tenant: freeze.Tenant, ID: freeze.ID, Root: target.Root,
			Generation: seal.SealGeneration, Kind: tenantPinCutoverSeal}
		state.SourceSeal = &seal
		return seal, true, nil
	})
}

// CurrentTenantCutoverSeal returns the committed seal from the serial protection record.
func (s *TenantStore) CurrentTenantCutoverSeal(ctx context.Context, tenant string) (*storage.ScyllaCutoverSeal, error) {
	state, err := s.tenantProtection(ctx, tenant)
	if err != nil {
		return nil, err
	}
	return state.SourceSeal, nil
}

// validScyllaCutoverTarget validates the source coordinates in a staged receipt.
func validScyllaCutoverTarget(target storage.ScyllaCutoverTarget) bool {
	return storage.ValidRuntimeIdentifier(target.Tenant) && storage.ValidRuntimeIdentifier(target.TargetID) &&
		(target.Root == "" || validNodeRef(target.Root)) && validNodeRef(target.ArchiveSHA256) &&
		target.Revision > 0 && target.Revision < math.MaxInt64 && target.StorageEpoch > 0 && target.StorageEpoch < math.MaxInt64 &&
		target.CatalogVersion >= 1 && target.CatalogVersion <= catalogVersion
}

// validTenantCutoverSeal checks both sides of the association before trusting the protection row.
func validTenantCutoverSeal(seal *storage.ScyllaCutoverSeal, pin TenantPin) bool {
	return seal != nil && validScyllaCutoverTarget(seal.Target) && seal.Target.Tenant == pin.Tenant &&
		seal.Operation == pin.ID && seal.Target.Root == pin.Root && seal.SealGeneration == pin.Generation &&
		seal.FreezeGeneration > 0 && seal.FreezeGeneration < seal.SealGeneration && !seal.SealedAt.IsZero()
}

// verifyCutoverArchiveHead compares the archive position and regenerates its canonical manifest digest.
func verifyCutoverArchiveHead(ctx context.Context, snapshot Snapshot, target storage.ScyllaCutoverTarget) error {
	head := snapshot.head
	if head.root != target.Root || head.revision != target.Revision || head.epoch != target.StorageEpoch {
		return ErrCutoverArchiveMismatch
	}
	archive := TenantArchive{Tenant: snapshot.tenant, Root: head.root, Revision: head.revision, StorageEpoch: head.epoch,
		CommittedAt: head.committedAt, FormatVersion: tenantArchiveVersion(head.packed, false), CatalogVersion: target.CatalogVersion}
	// The freeze pins this root. Its snapshot records determine the format without opening the source object directory.
	err := walkReachableNodes(ctx, head.root, snapshot.readNodeBody, func(_ string, node treeNode, _ []byte) error {
		if strings.HasPrefix(node.Key, graphSnapshotFamily+"/") {
			return errCutoverHasGraphObjects
		}
		return nil
	})
	if errors.Is(err, errCutoverHasGraphObjects) {
		archive.FormatVersion = tenantArchiveVersion(head.packed, true)
	} else if err != nil {
		return err
	}
	digest, err := archive.manifestDigest()
	if err != nil || digest != target.ArchiveSHA256 {
		return ErrCutoverArchiveMismatch
	}
	return nil
}
