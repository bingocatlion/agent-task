// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

type quorumBatchFixture struct {
	nativeMutationProtectionFixture
	loseInsert atomic.Bool
	badRead    bool
	reads      int
}

func TestScyllaQuorumConditionalNodeBatchRejectsOversizedGroups(t *testing.T) {
	// The CQL session is absent, so this also verifies the check runs before
	// constructing or sending a statement.
	db := &cqlCatalog{}
	refs := make([]string, maxConditionalNodeGroupRefs+1)
	if applied, err := db.insertNodeGroup(t.Context(), "tenant", refs, nil); applied || err != nil {
		t.Fatalf("oversized conditional batch was not left to the single-node path: %t, %v", applied, err)
	}
}

type streamedQuorumFixture struct {
	*memoryTenantBackend
	blocked  string
	resume   chan struct{}
	verified chan string
}

func (db *streamedQuorumFixture) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	if ref == db.blocked {
		select {
		case <-db.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return db.memoryTenantBackend.insertNode(ctx, tenant, ref, body)
}

func (db *streamedQuorumFixture) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	rows := make(map[string][]byte, len(refs))
	for _, ref := range refs {
		body, err := db.readNode(ctx, tenant, ref)
		if err != nil || body == nil {
			return nil, errors.Join(err, ErrNodeIntegrity)
		}
		rows[ref] = body
		db.verified <- ref
	}
	return rows, nil
}

func TestScyllaQuorumLargeStageContinuesBeyondASlowPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	refs := make([]string, quorumNodeWriteWindow+1)
	bodies := make(map[string][]byte, len(refs))
	for i := range refs {
		refs[i] = fmt.Sprintf("%02x%062x", i, i+1)
		bodies[refs[i]] = []byte(refs[i])
	}
	db := &streamedQuorumFixture{memoryTenantBackend: newMemoryTenantBackend(), blocked: refs[0],
		resume: make(chan struct{}), verified: make(chan string, len(refs))}
	tree := nodeTree{snapshot: Snapshot{store: &TenantStore{db: db}, tenant: "stream-test"}, staged: bodies}
	result := make(chan error, 1)
	go func() { result <- tree.persistQuorumTree(ctx, refs, db) }()
	for range quorumNodeWriteWindow {
		select {
		case ref := <-db.verified:
			if ref == refs[0] {
				t.Fatal("the blocked node was reported as verified")
			}
		case <-ctx.Done():
			t.Fatal("a blocked partition prevented the next window from verifying its nodes")
		}
	}
	select {
	case <-result:
		t.Fatal("staging finished before verifying the slow partition")
	default:
	}
	close(db.resume)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

// bucketObservationFixture pauses the first CAS so the test can observe which
// independent partitions receive a write while it is in flight.
type bucketObservationFixture struct {
	*quorumBatchFixture
	firstRef string
	started  chan string
	resume   chan struct{}
}

func (db *bucketObservationFixture) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	db.started <- ref
	if ref == db.firstRef {
		select {
		case <-db.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return db.quorumBatchFixture.insertNode(ctx, tenant, ref, body)
}

func TestScyllaQuorumBatchSerializesConditionalWritesWithinBucket(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first := []byte("first immutable object")
	firstRef := contentRef(first)
	firstBucket, err := bucketFor(firstRef)
	if err != nil {
		t.Fatal(err)
	}
	var same, other []byte
	for n := 0; same == nil || other == nil; n++ {
		body := fmt.Appendf(nil, "staged object %d", n)
		bucket, err := bucketFor(contentRef(body))
		if err != nil {
			t.Fatal(err)
		}
		if bucket == firstBucket {
			same = body
		} else if other == nil {
			other = body
		}
	}
	sameRef, otherRef := contentRef(same), contentRef(other)
	db := &bucketObservationFixture{
		quorumBatchFixture: &quorumBatchFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
			protectionTestBackend: newProtectionTestBackend(), group: t.Name(),
		}},
		firstRef: firstRef, started: make(chan string, 3), resume: make(chan struct{}),
	}
	tree := nodeTree{
		snapshot: Snapshot{store: &TenantStore{db: db}, tenant: "tenant"},
		staged:   map[string][]byte{firstRef: first, sameRef: same, otherRef: other},
	}
	done := make(chan error, 1)
	go func() {
		done <- tree.persistQuorumBatch(ctx, []string{firstRef, sameRef, otherRef}, db)
	}()
	for range 2 {
		select {
		case ref := <-db.started:
			if ref == sameRef {
				t.Fatal("a second conditional write started in the occupied bucket")
			}
		case <-ctx.Done():
			t.Fatal("independent buckets did not stage concurrently")
		}
	}
	select {
	case <-db.started:
		t.Fatal("a second conditional write started in the occupied bucket")
	case <-time.After(100 * time.Millisecond):
	}
	close(db.resume)
	if err := <-done; err != nil || db.reads != 1 {
		t.Fatalf("expected a full quorum readback after all staged writes: reads=%d error=%v", db.reads, err)
	}
}

func (db *quorumBatchFixture) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	if db.loseInsert.CompareAndSwap(true, false) {
		return errors.New("unconfirmed immutable object insert")
	}
	return db.protectionTestBackend.insertNode(ctx, tenant, ref, body)
}

func (db *quorumBatchFixture) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	db.reads++
	rows := make(map[string][]byte, len(refs))
	for _, ref := range refs {
		body, err := db.readNode(ctx, tenant, ref)
		if err != nil || len(body) == 0 {
			return nil, errors.Join(ErrNodeIntegrity, err)
		}
		rows[ref] = body
	}
	if db.badRead && len(refs) > 0 {
		rows[refs[0]] = []byte("different immutable object contents")
	}
	return rows, nil
}

func TestScyllaQuorumStagingRechecksPreviouslyVerifiedRows(t *testing.T) {
	ctx := t.Context()
	body := []byte("exact immutable task contents")
	ref := contentRef(body)
	for _, sample := range []struct {
		name    string
		corrupt bool
	}{
		{name: "collected node is restored"},
		{name: "corrupt node rejects staging", corrupt: true},
	} {
		t.Run(sample.name, func(t *testing.T) {
			db := &quorumBatchFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
				protectionTestBackend: newProtectionTestBackend(), group: t.Name(),
			}, badRead: sample.corrupt}
			tree := nodeTree{
				snapshot: Snapshot{store: &TenantStore{db: db}, tenant: "tenant", verifiedStage: map[string]struct{}{ref: {}}},
				staged:   map[string][]byte{ref: body},
			}
			if sample.corrupt {
				if err := db.insertNode(ctx, "tenant", ref, body); err != nil {
					t.Fatal(err)
				}
			}
			err := tree.persistQuorumBatch(ctx, []string{ref}, db)
			if sample.corrupt {
				if !errors.Is(err, ErrNodeIntegrity) || db.reads != 1 {
					t.Fatalf("expected corruption to halt staging: reads=%d, %v", db.reads, err)
				}
				return
			}
			stored, readErr := db.readNode(ctx, "tenant", ref)
			if err != nil || readErr != nil || db.reads != 2 || !bytes.Equal(stored, body) {
				t.Fatalf("expected the missing row to be written and verified: reads=%d, %v, %v", db.reads, err, readErr)
			}
		})
	}
}

func TestScyllaQuorumStagingVerifiesMediumTreeInOneWindow(t *testing.T) {
	db := &quorumBatchFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
		protectionTestBackend: newProtectionTestBackend(), group: t.Name(),
	}}
	tree := nodeTree{
		snapshot: Snapshot{store: &TenantStore{db: db}, tenant: "tenant"},
		staged:   make(map[string][]byte),
	}
	var root string
	for i := range 24 {
		var err error
		root, err = tree.change(t.Context(), root, Mutation{Key: fmt.Sprintf("node-%d", i), Value: []byte("value")})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := tree.persist(t.Context(), root); err != nil {
		t.Fatal(err)
	}
	if db.reads != 1 {
		t.Fatalf("expected the medium tree to complete one quorum verification window, got %d", db.reads)
	}
}

func TestScyllaQuorumBatchVerifiesRecoveredObjectsBeforePublishing(t *testing.T) {
	db := &quorumBatchFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
		protectionTestBackend: newProtectionTestBackend(), group: t.Name(),
	}}
	store := &TenantStore{db: db}
	ctx := t.Context()
	root, err := store.Read(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	db.loseInsert.Store(true)
	published, err := root.Apply(ctx, []Mutation{{Key: "first", Value: []byte("known")}, {Key: "second", Value: []byte("recovered")}})
	if err != nil || published.head.revision != 1 || db.reads != 2 {
		t.Fatalf("missing object did not require a renewed quorum check: revision=%d reads=%d error=%v", published.head.revision, db.reads, err)
	}
	for key, expected := range map[string]string{"first": "known", "second": "recovered"} {
		body, found, err := published.Get(ctx, key)
		if err != nil || !found || string(body) != expected {
			t.Fatalf("published batch lost %s: %q %t %v", key, body, found, err)
		}
	}
	db.badRead = true
	if _, err := published.Apply(ctx, []Mutation{{Key: "unverified", Value: []byte("must not publish")}}); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("unexpected conflicting quorum readback result: %v", err)
	}
	current, err := store.Read(ctx, "tenant")
	if err != nil || current.head != published.head {
		t.Fatalf("unverified object advanced the tenant root: %+v %v", current.head, err)
	}
}

type canceledQuorumReadbackFixture struct {
	*quorumBatchFixture
	cancel context.CancelFunc
}

func (db *canceledQuorumReadbackFixture) readNodes(ctx context.Context, _ string, _ []string) (map[string][]byte, error) {
	db.cancel()
	return nil, ctx.Err()
}

func TestScyllaQuorumBatchPreservesReadbackCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db := &canceledQuorumReadbackFixture{
		quorumBatchFixture: &quorumBatchFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
			protectionTestBackend: newProtectionTestBackend(), group: t.Name(),
		}},
		cancel: cancel,
	}
	body := []byte("confirmed write before canceled verification")
	ref := contentRef(body)
	tree := nodeTree{
		snapshot: Snapshot{store: &TenantStore{db: db}, tenant: "tenant"},
		staged:   map[string][]byte{ref: body},
	}
	err := tree.persistQuorumBatch(ctx, []string{ref}, db)
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("canceled quorum readback returned %v", err)
	}
}
