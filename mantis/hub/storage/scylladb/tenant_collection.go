// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

const maxCollectionBatch = 64

var (
	ErrCollectionBatchPending = errors.New("ScyllaDB collection has an unfinished deletion batch")
	ErrCollectionBatchChanged = errors.New("ScyllaDB collection batch identifier does not match the request")
)

type collectionNode struct {
	Ref, Incarnation string
	CreatedAt        time.Time
}

type tenantNodeRemoval interface {
	readCollectionNode(context.Context, string, string) (collectionNode, bool, error)
	stampCollectionNode(context.Context, string, collectionNode, string) error
	deleteCollectionNode(context.Context, string, collectionNode) (bool, error)
}

type tenantCollectionBatch struct {
	ID                      string
	Generation              int64
	HeadRevision, HeadEpoch int64
	HeadRoot                string
	Limit                   int
	Nodes                   []collectionNode
}

// TenantCollectionReceipt records that each selected row incarnation is no longer present.
type TenantCollectionReceipt struct {
	BatchID    string
	Generation int64
	Limit      int
	Retired    int
}

type tenantCollectionWork struct {
	batch   *tenantCollectionBatch
	receipt *TenantCollectionReceipt
}

func validateCollectionJournal(state tenantProtectionState) error {
	if state.Deletion == nil && len(state.CollectionReceipts) == 0 {
		return nil
	}
	fence := state.Collection
	if fence == nil || fence.GraphProject != "" {
		return ErrNodeIntegrity
	}
	for id, receipt := range state.CollectionReceipts {
		if id != receipt.BatchID || !storage.ValidRuntimeIdentifier(id) || receipt.Generation != fence.Generation ||
			receipt.Limit < 1 || receipt.Limit > maxCollectionBatch || receipt.Retired < 0 || receipt.Retired > receipt.Limit {
			return ErrNodeIntegrity
		}
	}
	if batch := state.Deletion; batch != nil {
		if batch.Generation != fence.Generation || !storage.ValidRuntimeIdentifier(batch.ID) ||
			batch.Limit < 1 || batch.Limit > maxCollectionBatch || len(batch.Nodes) > batch.Limit {
			return ErrNodeIntegrity
		}
		if batch.HeadRevision < 0 || batch.HeadEpoch < 0 || (batch.HeadRevision == 0 && batch.HeadRoot != "") ||
			(batch.HeadRevision > 0 && (batch.HeadEpoch < 1 || (batch.HeadRoot != "" && !validNodeRef(batch.HeadRoot)))) {
			return ErrNodeIntegrity
		}
		if _, completed := state.CollectionReceipts[batch.ID]; completed {
			return ErrNodeIntegrity
		}
		for i, node := range batch.Nodes {
			_, protected := slices.BinarySearch(fence.Roots, node.Ref)
			if !validCollectionNode(node, node.Ref) || node.Incarnation == "" || !node.CreatedAt.Before(fence.Before) ||
				node.Ref == batch.HeadRoot || protected || (i > 0 && node.Ref <= batch.Nodes[i-1].Ref) {
				return ErrNodeIntegrity
			}
		}
	}
	return nil
}

func validCollectionNode(node collectionNode, ref string) bool {
	return node.Ref == ref && validNodeRef(ref) && !node.CreatedAt.IsZero() &&
		(node.Incarnation == "" || storage.ValidRuntimeIdentifier(node.Incarnation))
}

func collectionWork(state tenantProtectionState, fence TenantCollectionFence, id string, limit int) (tenantCollectionWork, error) {
	var work tenantCollectionWork
	if !sameTenantCollection(fence, state.Collection) {
		return work, ErrCollectionFenceLost
	}
	if prior, found := state.CollectionReceipts[id]; found {
		if prior.Limit != limit {
			return work, ErrCollectionBatchChanged
		}
		work.receipt = &prior
		return work, nil
	}
	if pending := state.Deletion; pending != nil {
		if pending.ID != id {
			return work, ErrCollectionBatchPending
		}
		if pending.Limit != limit {
			return work, ErrCollectionBatchChanged
		}
		work.batch = pending
	}
	return work, nil
}

// CollectTenantNodes removes one bounded batch using a durable fence and retry identifier.
func (s *TenantStore) CollectTenantNodes(ctx context.Context, fence TenantCollectionFence, id string, limit int) (TenantCollectionReceipt, error) {
	var empty TenantCollectionReceipt
	if !storage.ValidRuntimeIdentifier(fence.Tenant) || !storage.ValidRuntimeIdentifier(fence.ID) || fence.Generation < 1 || fence.GraphProject != "" {
		return empty, ErrCollectionFenceLost
	}
	if !storage.ValidRuntimeIdentifier(id) || limit < 1 || limit > maxCollectionBatch {
		return empty, errors.New("ScyllaDB collection requires a batch ID and a limit between 1 and 64")
	}
	gate, hasGate := s.db.(tenantProtectionBackend)
	db, hasRemoval := s.db.(tenantNodeRemoval)
	if !hasGate || !hasRemoval {
		return empty, errors.New("ScyllaDB tenant node removal is unavailable")
	}
	state, err := readTenantProtection(ctx, gate, fence.Tenant)
	if err != nil {
		return empty, err
	}
	work, err := collectionWork(state, fence, id, limit)
	if err != nil {
		return empty, err
	}
	if work.receipt != nil {
		return *work.receipt, nil
	}
	if work.batch == nil {
		work, err = s.reserveTenantCollection(ctx, db, fence, id, limit)
		if err != nil {
			return empty, err
		}
		if work.receipt != nil {
			return *work.receipt, nil
		}
	}
	current, err := s.Read(ctx, fence.Tenant)
	if err != nil {
		return empty, err
	}
	batch := work.batch
	if !sameTenantHeadPosition(current.head, tenantHead{revision: batch.HeadRevision, epoch: batch.HeadEpoch, root: batch.HeadRoot}) {
		return empty, ErrHeadChanged
	}
	for _, node := range batch.Nodes {
		if err := retireCollectionNode(ctx, db, fence.Tenant, node); err != nil {
			return empty, err
		}
	}
	return s.completeTenantCollection(ctx, fence, id, limit)
}

func (s *TenantStore) reserveTenantCollection(ctx context.Context, db tenantNodeRemoval, fence TenantCollectionFence, id string, limit int) (tenantCollectionWork, error) {
	plan, err := s.PlanProtectedTenantCollection(ctx, fence)
	if err != nil {
		return tenantCollectionWork{}, err
	}
	batch := tenantCollectionBatch{ID: id, Generation: fence.Generation, HeadRevision: plan.Revision,
		HeadEpoch: plan.StorageEpoch, HeadRoot: plan.Root, Limit: limit, Nodes: make([]collectionNode, 0, limit)}
	for _, ref := range plan.Candidates {
		row, found, err := prepareCollectionNode(ctx, db, plan.Tenant, ref, plan.Before)
		if err != nil {
			return tenantCollectionWork{}, err
		}
		if found {
			batch.Nodes = append(batch.Nodes, row)
			if len(batch.Nodes) == limit {
				break
			}
		}
	}
	return changeTenantProtection(ctx, s, fence.Tenant, func(state *tenantProtectionState) (tenantCollectionWork, bool, error) {
		work, err := collectionWork(*state, fence, id, limit)
		if err != nil || work.batch != nil || work.receipt != nil {
			return work, false, err
		}
		state.Deletion = &batch
		return tenantCollectionWork{batch: &batch}, true, nil
	})
}

func prepareCollectionNode(ctx context.Context, db tenantNodeRemoval, tenant, ref string, cutoff time.Time) (collectionNode, bool, error) {
	row, found, err := db.readCollectionNode(ctx, tenant, ref)
	if err != nil || !found {
		return row, false, err
	}
	if !validCollectionNode(row, ref) {
		return collectionNode{}, false, ErrNodeIntegrity
	}
	if !row.CreatedAt.Before(cutoff) {
		return collectionNode{}, false, nil
	}
	if row.Incarnation != "" {
		return row, true, nil
	}

	// Reserve only non-null stamps. A delayed delete may run after a legacy row was recreated.
	stampErr := db.stampCollectionNode(ctx, tenant, row, "node_"+rand.Text())
	stamped, found, err := db.readCollectionNode(ctx, tenant, ref)
	if err != nil || !found {
		return collectionNode{}, false, errors.Join(stampErr, err)
	}
	if !validCollectionNode(stamped, ref) {
		return collectionNode{}, false, ErrNodeIntegrity
	}
	if !stamped.CreatedAt.Equal(row.CreatedAt) {
		return collectionNode{}, false, nil
	}
	if stamped.Incarnation == "" {
		return collectionNode{}, false, errors.Join(ErrCommitUnknown, stampErr)
	}
	return stamped, true, nil
}

func retireCollectionNode(ctx context.Context, db tenantNodeRemoval, tenant string, node collectionNode) error {
	applied, deleteErr := db.deleteCollectionNode(ctx, tenant, node)
	if applied && deleteErr == nil {
		return nil
	}
	current, found, err := db.readCollectionNode(ctx, tenant, node.Ref)
	if err == nil && !found {
		return nil
	}
	if err == nil {
		if !validCollectionNode(current, node.Ref) {
			return ErrNodeIntegrity
		}
		if current.Incarnation != node.Incarnation {
			return nil
		}
	}
	return errors.Join(fmt.Errorf("%w: could not confirm retirement of a ScyllaDB node", ErrCommitUnknown), deleteErr, err)
}

func (s *TenantStore) completeTenantCollection(ctx context.Context, fence TenantCollectionFence, id string, limit int) (TenantCollectionReceipt, error) {
	return changeTenantProtection(ctx, s, fence.Tenant, func(state *tenantProtectionState) (TenantCollectionReceipt, bool, error) {
		work, err := collectionWork(*state, fence, id, limit)
		if err != nil {
			return TenantCollectionReceipt{}, false, err
		}
		if work.receipt != nil {
			return *work.receipt, false, nil
		}
		if work.batch == nil {
			return TenantCollectionReceipt{}, false, ErrCollectionFenceLost
		}
		receipt := TenantCollectionReceipt{BatchID: id, Generation: fence.Generation, Limit: limit, Retired: len(work.batch.Nodes)}
		if state.CollectionReceipts == nil {
			state.CollectionReceipts = make(map[string]TenantCollectionReceipt)
		}
		state.CollectionReceipts[id] = receipt
		state.Deletion = nil
		return receipt, true, nil
	})
}
