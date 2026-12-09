//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"errors"
	"testing"
)

func TestLiveScyllaTenantConditionalNodeBatchRetainsExistingIncarnations(t *testing.T) {
	backend, store, _ := liveRuntimeStores(t)
	ctx := t.Context()
	refs, bodies := sameBucketFixtureNodes()
	const tenant = "batch-fixture"
	const mixedTenant = "batch-with-existing"
	waitForFixtureReplicaStop(t)

	other := []byte("different-bucket-node")
	otherRef := contentRef(other)
	bucket, err := bucketFor(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	if otherBucket, err := bucketFor(otherRef); err != nil || otherBucket == bucket {
		t.Fatalf("expected fixture content in another partition: %v", err)
	}
	crossPartition := map[string][]byte{refs[0]: bodies[refs[0]], otherRef: other}
	if applied, err := backend.insertNodeGroup(ctx, tenant, []string{refs[0], otherRef}, crossPartition); applied || !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("cross-partition conditional group reached CQL: %t, %v", applied, err)
	}
	if row, err := backend.readNode(ctx, tenant, refs[0]); row != nil || err != nil {
		t.Fatalf("rejecting a cross-partition batch left a staged row: %v", err)
	}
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
	if got := counters.nodes.Load(); got != 3 {
		t.Errorf("staging attempted two nodes in a rejected batch and one fallback insert, measured %d", got)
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

func TestLiveScyllaTenantReusesPresentStagedNodesWhenOneIsMissing(t *testing.T) {
	backend, store, _ := liveRuntimeStores(t)
	ctx := t.Context()
	const tenant = "retry-with-missing"
	refs, bodies := sameBucketFixtureNodes()
	third := []byte("staged object in another bucket")
	thirdRef := contentRef(third)
	refs = append(refs, thirdRef)
	bodies[thirdRef] = third
	before := make(map[string]collectionNode)
	for _, ref := range []string{refs[0], thirdRef} {
		if err := backend.insertNode(ctx, tenant, ref, bodies[ref]); err != nil {
			t.Fatal(err)
		}
		node, found, err := backend.readCollectionNode(ctx, tenant, ref)
		if err != nil || !found {
			t.Fatalf("fixture node %s was not found: %v", ref, err)
		}
		before[ref] = node
	}
	counters := &hotTenantCounters{}
	observed := &observedLoadCatalog{cqlCatalog: backend.cqlCatalog, counters: counters}
	store.db = observed
	verified := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		verified[ref] = struct{}{}
	}
	tree := nodeTree{snapshot: Snapshot{store: store, tenant: tenant, verifiedStage: verified}, staged: bodies}
	if err := tree.persistQuorumBatch(ctx, refs, observed); err != nil {
		t.Fatal(err)
	}
	if attempts := counters.nodes.Load(); attempts != 1 {
		t.Fatalf("expected one conditional insert for the missing node, got %d", attempts)
	}
	for ref, original := range before {
		after, found, err := backend.readCollectionNode(ctx, tenant, ref)
		if err != nil || !found || after.Incarnation != original.Incarnation || !after.CreatedAt.Equal(original.CreatedAt) {
			t.Fatalf("retry changed existing node %s: %v", ref, err)
		}
	}
	rows, err := backend.readNodes(ctx, tenant, refs)
	if err != nil || !bytes.Equal(rows[refs[1]], bodies[refs[1]]) {
		t.Fatalf("retry did not stage the missing object's exact bytes: %v", err)
	}
}
