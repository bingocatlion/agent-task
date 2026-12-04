// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"slices"
	"time"
)

type tenantNodeInventory interface {
	visitTenantNodes(context.Context, string, func(string, time.Time) error) error
}

// TenantNodeCollection reports reachability for one serial head and the supplied protected roots.
type TenantNodeCollection struct {
	Tenant         string
	Revision       int64
	StorageEpoch   int64
	Root           string
	Before         time.Time
	Candidates     []string
	Reachable      int
	RetainedRecent int
}

// PlanTenantNodeCollection inspects inventory without deleting or authorizing deletion.
// retainedRoots holds snapshot, backup and staged roots known to the maintenance caller.
func (s *TenantStore) PlanTenantNodeCollection(ctx context.Context, tenant string, retainedRoots []string, before time.Time) (TenantNodeCollection, error) {
	var empty TenantNodeCollection
	current, err := s.Read(ctx, tenant)
	if err != nil {
		return empty, err
	}
	inventory, ok := s.db.(tenantNodeInventory)
	if !ok {
		return empty, errors.New("ScyllaDB tenant node inventory is unavailable")
	}
	now, err := leaseTime(ctx, current)
	if err != nil {
		return empty, err
	}
	if before.IsZero() || before.After(now) {
		return empty, errors.New("ScyllaDB retention watermark must be at or before the verified clock")
	}
	plan := TenantNodeCollection{Tenant: tenant, Revision: current.head.revision, StorageEpoch: current.head.epoch,
		Root: current.head.root, Before: before.UTC(), Candidates: []string{}}
	protected := make(map[string]bool)
	roots := append(slices.Clone(retainedRoots), current.head.root)
	slices.Sort(roots)
	for _, root := range slices.Compact(roots) {
		if err := walkReachable(ctx, root, current.readNodeBody, func(ref string, _ []byte) {
			protected[ref] = true
		}); err != nil {
			return empty, err
		}
	}
	plan.Reachable = len(protected)
	if err := inventory.visitTenantNodes(ctx, tenant, func(ref string, createdAt time.Time) error {
		if !validNodeRef(ref) || createdAt.IsZero() {
			return ErrNodeIntegrity
		}
		if protected[ref] {
			return nil
		}
		if !createdAt.Before(before) {
			plan.RetainedRecent++
		} else {
			plan.Candidates = append(plan.Candidates, ref)
		}
		return nil
	}); err != nil {
		return empty, err
	}
	next, err := s.Read(ctx, tenant)
	if err != nil {
		return empty, err
	}
	if next.head != current.head {
		return empty, ErrHeadChanged
	}
	slices.Sort(plan.Candidates)
	return plan, nil
}
