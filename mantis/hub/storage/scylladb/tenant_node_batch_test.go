// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"testing"
)

type conditionalBucketFixture struct {
	*quorumBatchFixture
	batches     int
	singles     int
	rejectBatch bool
}

func (db *conditionalBucketFixture) insertNodeGroup(ctx context.Context, tenant string, refs []string, bodies map[string][]byte) (bool, error) {
	db.batches++
	if db.rejectBatch {
		return false, nil
	}
	for _, ref := range refs {
		if err := db.quorumBatchFixture.insertNode(ctx, tenant, ref, bodies[ref]); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (db *conditionalBucketFixture) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	db.singles++
	return db.quorumBatchFixture.insertNode(ctx, tenant, ref, body)
}

func sameBucketFixtureNodes() ([]string, map[string][]byte) {
	first := []byte("first immutable object")
	other := []byte("staged object 290")
	firstRef, otherRef := contentRef(first), contentRef(other)
	return []string{firstRef, otherRef}, map[string][]byte{firstRef: first, otherRef: other}
}

func TestScyllaQuorumStagingBatchesConditionalWritesInOneBucket(t *testing.T) {
	for _, test := range []struct {
		name        string
		rejectBatch bool
		wantSingles int
	}{
		{"new objects", false, 0},
		{"conditional batch not applied", true, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			refs, bodies := sameBucketFixtureNodes()
			db := &conditionalBucketFixture{quorumBatchFixture: &quorumBatchFixture{
				nativeMutationProtectionFixture: nativeMutationProtectionFixture{protectionTestBackend: newProtectionTestBackend(), group: t.Name()},
			}, rejectBatch: test.rejectBatch}
			tree := nodeTree{snapshot: Snapshot{store: &TenantStore{db: db}, tenant: "tenant"}, staged: bodies}
			if err := tree.persistQuorumBatch(t.Context(), refs, db); err != nil {
				t.Fatal(err)
			}
			if db.batches != 1 || db.singles != test.wantSingles || db.reads != 1 {
				t.Fatalf("expected one conditional batch, %d single writes and a quorum readback; got %d, %d, %d", test.wantSingles, db.batches, db.singles, db.reads)
			}
		})
	}
}
