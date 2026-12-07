//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"testing"
)

func TestLiveScyllaTenantConditionalNodeBatchRetainsExistingIncarnations(t *testing.T) {
	backend, store, _ := liveRuntimeStores(t)
	ctx := t.Context()
	refs, bodies := sameBucketFixtureNodes()
	const tenant = "batch-fixture"
	const mixedTenant = "batch-with-existing"
	if applied, err := backend.insertNodeGroup(ctx, tenant, refs, bodies); err != nil || !applied {
		t.Fatalf("new bucket objects did not commit as one conditional batch: %t, %v", applied, err)
	}
	rows, err := backend.readNodes(ctx, tenant, refs)
	if err != nil || !bytes.Equal(rows[refs[0]], bodies[refs[0]]) || !bytes.Equal(rows[refs[1]], bodies[refs[1]]) {
		t.Fatalf("quorum read did not return the batch bytes: %v", err)
	}
	if err := backend.insertNode(ctx, mixedTenant, refs[0], bodies[refs[0]]); err != nil {
		t.Fatal(err)
	}
	before, found, err := backend.readCollectionNode(ctx, mixedTenant, refs[0])
	if err != nil || !found || before.Incarnation == "" {
		t.Fatalf("read the existing node incarnation: %v", err)
	}
	if applied, err := backend.insertNodeGroup(ctx, mixedTenant, refs, bodies); err != nil || applied {
		t.Fatalf("the existing row should reject the whole conditional batch: %t, %v", applied, err)
	}
	if unseen, err := backend.readNode(ctx, mixedTenant, refs[1]); err != nil || unseen != nil {
		t.Fatalf("rejected conditional batch partially staged a row: %v", err)
	}
	counters := &hotTenantCounters{}
	observed := &observedLoadCatalog{cqlCatalog: backend.cqlCatalog, counters: counters}
	store.db = observed
	tree := nodeTree{snapshot: Snapshot{store: store, tenant: mixedTenant}, staged: bodies}
	if err := tree.persistQuorumBatch(ctx, refs, observed); err != nil {
		t.Fatalf("individual fallback failed to supply the missing object: %v", err)
	}
	if got := counters.nodes.Load(); got != 4 {
		t.Errorf("staging attempted two nodes in a rejected batch and two fallback inserts, measured %d", got)
	}
	if counters.nodeWritesBatched.Load() != 1 || counters.nodeBatchRejected.Load() != 1 {
		t.Fatal("the staged fallback did not record its rejected native batch")
	}
	after, found, err := backend.readCollectionNode(ctx, mixedTenant, refs[0])
	if err != nil || !found || after.Incarnation != before.Incarnation || !after.CreatedAt.Equal(before.CreatedAt) {
		t.Fatalf("fallback replaced the existing immutable node: %v", err)
	}
	if _, found, err := backend.readCollectionNode(ctx, mixedTenant, refs[1]); err != nil || !found {
		t.Fatalf("fallback did not persist the missing object: %v", err)
	}
	t.Log("ScyllaDB committed a same-bucket conditional batch and preserved the original incarnation on fallback")
}
