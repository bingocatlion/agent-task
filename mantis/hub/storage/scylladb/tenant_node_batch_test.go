// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"testing"
)

type conditionalBucketFixture struct {
	*quorumBatchFixture
	batches     int
	singles     int
	rejectBatch bool
	corruptRead bool
	groupReads  int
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

func (db *conditionalBucketFixture) readAvailableNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	db.groupReads++
	rows := make(map[string][]byte)
	for _, ref := range refs {
		body, err := db.readNode(ctx, tenant, ref)
		if err != nil {
			return nil, err
		}
		if body != nil {
			rows[ref] = body
		}
	}
	if db.corruptRead {
		rows[refs[0]] = []byte("corrupt")
	}
	return rows, nil
}

func TestScyllaRetryStagingOnlyRecreatesMissingNodes(t *testing.T) {
	ctx := t.Context()
	refs, bodies := sameBucketFixtureNodes()
	third := []byte("staged object in another bucket")
	thirdRef := contentRef(third)
	refs = append(refs, thirdRef)
	bodies[thirdRef] = third
	backend := newProtectionTestBackend()
	for _, ref := range []string{refs[0], thirdRef} {
		if err := backend.insertNode(ctx, "tenant", ref, bodies[ref]); err != nil {
			t.Fatal(err)
		}
	}
	db := &conditionalBucketFixture{quorumBatchFixture: &quorumBatchFixture{
		nativeMutationProtectionFixture: nativeMutationProtectionFixture{protectionTestBackend: backend, group: t.Name()},
	}}
	verified := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		verified[ref] = struct{}{}
	}
	tree := nodeTree{snapshot: Snapshot{store: &TenantStore{db: db}, tenant: "tenant", verifiedStage: verified}, staged: bodies}
	if err := tree.persistQuorumBatch(ctx, refs, db); err != nil {
		t.Fatal(err)
	}
	if db.groupReads != 1 || db.batches != 0 || db.singles != 1 || db.reads != 1 {
		t.Fatalf("expected one reconciliation read and one verified insert for the missing node: reads=%d batches=%d inserts=%d checks=%d",
			db.groupReads, db.batches, db.singles, db.reads)
	}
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

func TestScyllaQuorumStagingReconcilesOnlyMissingObjectsInRejectedBatch(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		name := "exact existing object"
		if corrupt {
			name = "corrupt existing object"
		}
		t.Run(name, func(t *testing.T) {
			refs, bodies := sameBucketFixtureNodes()
			backend := newProtectionTestBackend()
			if err := backend.insertNode(t.Context(), "tenant", refs[0], bodies[refs[0]]); err != nil {
				t.Fatal(err)
			}
			db := &conditionalBucketFixture{quorumBatchFixture: &quorumBatchFixture{
				nativeMutationProtectionFixture: nativeMutationProtectionFixture{protectionTestBackend: backend, group: t.Name()},
			}, rejectBatch: true, corruptRead: corrupt}
			tree := nodeTree{snapshot: Snapshot{store: &TenantStore{db: db}, tenant: "tenant"}, staged: bodies}
			err := tree.persistQuorumBatch(t.Context(), refs, db)
			if corrupt {
				if !errors.Is(err, ErrNodeIntegrity) || db.singles != 0 {
					t.Fatalf("corrupt object did not stop staging: writes=%d, error=%v", db.singles, err)
				}
				return
			}
			if err != nil || db.singles != 1 || db.groupReads != 1 || db.reads != 1 {
				t.Fatalf("expected one missing insert and complete quorum verification: inserts=%d group reads=%d checks=%d error=%v",
					db.singles, db.groupReads, db.reads, err)
			}
		})
	}
}
