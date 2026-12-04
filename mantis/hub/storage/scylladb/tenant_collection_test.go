// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"
)

func TestScyllaCollectionCannotDeleteRecreatedContentAfterEndingItsFence(t *testing.T) {
	// given
	ctx := t.Context()
	db := newCollectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	base, err := a.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	retired, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("prior")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retired.Apply(ctx, []Mutation{{Key: "task", Value: []byte("current")}}); err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	db.metadata[memoryNodeKey{tenant: "team", ref: retired.head.root}] = collectionNode{Ref: retired.head.root, CreatedAt: cutoff.Add(-time.Second)} // pre-migration row
	fence, err := a.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	db.beforeDelete = func() {
		if err := b.EndTenantCollection(ctx, fence); !errors.Is(err, ErrCollectionBatchPending) {
			t.Fatalf("collector ended while deletion was reserved: %v", err)
		}
		receipt, err := b.CollectTenantNodes(ctx, fence, "batch-one", 1)
		if err != nil || receipt.Retired != 1 {
			t.Fatalf("peer did not finish reserved batch: %+v %v", receipt, err)
		}
		if err := b.EndTenantCollection(ctx, fence); err != nil {
			t.Fatal(err)
		}
		view, err := b.Read(ctx, "team")
		if err != nil {
			t.Fatal(err)
		}
		recreated, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("prior")}})
		if err != nil || recreated.head.root != retired.head.root {
			t.Fatalf("content was not recreated under the same ref: %+v %v", recreated.head, err)
		}
		key := memoryNodeKey{tenant: "team", ref: recreated.head.root}
		record := db.metadata[key]
		record.CreatedAt = cutoff.Add(-time.Second)
		db.metadata[key] = record
	}

	// when
	_, err = a.CollectTenantNodes(ctx, fence, "batch-one", 1)

	// then
	if !errors.Is(err, ErrCollectionFenceLost) {
		t.Fatalf("stale executor did not observe release: %v", err)
	}
	latest, err := b.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, latest, "task", "prior", true)
}

// collectionTestBackend models immutable row recreation and conditional node deletion.
type collectionTestBackend struct {
	*protectionTestBackend
	metadata       map[memoryNodeKey]collectionNode
	sequence       int
	beforeDelete   func()
	beforeMetadata func()
	dropDelete     bool
	loseDelete     bool
}

func newCollectionTestBackend() *collectionTestBackend {
	return &collectionTestBackend{protectionTestBackend: newProtectionTestBackend(), metadata: map[memoryNodeKey]collectionNode{}}
}

func (db *collectionTestBackend) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	if err := db.protectionTestBackend.insertNode(ctx, tenant, ref, body); err != nil {
		return err
	}
	key := memoryNodeKey{tenant: tenant, ref: ref}
	if _, exists := db.metadata[key]; !exists {
		db.sequence++
		db.metadata[key] = collectionNode{Ref: ref, Incarnation: "node-" + strconv.Itoa(db.sequence), CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	}
	return nil
}

func (db *collectionTestBackend) visitTenantNodes(_ context.Context, tenant string, visit func(string, time.Time) error) error {
	for key := range db.nodes {
		if key.tenant == tenant {
			if err := visit(key.ref, db.metadata[key].CreatedAt); err != nil {
				return err
			}
		}
	}
	return nil
}

func (db *collectionTestBackend) readCollectionNode(_ context.Context, tenant, ref string) (collectionNode, bool, error) {
	if db.beforeMetadata != nil {
		hook := db.beforeMetadata
		db.beforeMetadata = nil
		hook()
	}
	key := memoryNodeKey{tenant: tenant, ref: ref}
	if _, exists := db.nodes[key]; !exists {
		return collectionNode{}, false, nil
	}
	return db.metadata[key], true, nil
}

func (db *collectionTestBackend) stampCollectionNode(_ context.Context, tenant string, row collectionNode, incarnation string) error {
	key := memoryNodeKey{tenant: tenant, ref: row.Ref}
	if _, exists := db.nodes[key]; exists && db.metadata[key] == row {
		row.Incarnation = incarnation
		db.metadata[key] = row
	}
	return nil
}

func (db *collectionTestBackend) deleteCollectionNode(_ context.Context, tenant string, node collectionNode) (bool, error) {
	if db.beforeDelete != nil {
		hook := db.beforeDelete
		db.beforeDelete = nil
		hook()
	}
	if db.dropDelete {
		db.dropDelete = false
		return false, errors.New("simulated delete timeout before application")
	}
	key := memoryNodeKey{tenant: tenant, ref: node.Ref}
	if _, found := db.nodes[key]; !found || db.metadata[key].Incarnation != node.Incarnation {
		return false, nil
	}
	delete(db.nodes, key)
	delete(db.metadata, key)
	if db.loseDelete {
		db.loseDelete = false
		return false, errors.New("simulated lost delete acknowledgment")
	}
	return true, nil
}

func TestScyllaCollectionResumesUnconfirmedBatchWithoutDeletingPinnedRoots(t *testing.T) {
	// given
	ctx := t.Context()
	db := newCollectionTestBackend()
	store := &TenantStore{db: db}
	base, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("held by reader")}}); err != nil {
		t.Fatal(err)
	}
	reader, err := store.OpenSnapshot(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	unneeded, err := reader.Apply(ctx, []Mutation{{Key: "task", Value: []byte("unneeded")}})
	if err != nil {
		t.Fatal(err)
	}
	published, err := unneeded.Apply(ctx, []Mutation{{Key: "task", Value: []byte("published")}})
	if err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().UTC().Add(-time.Minute)
	for _, ref := range []string{reader.head.root, unneeded.head.root} {
		key := memoryNodeKey{tenant: "team", ref: ref}
		row := db.metadata[key]
		row.CreatedAt = cutoff.Add(-time.Second)
		db.metadata[key] = row
	}
	orphan := nodeTree{snapshot: published, staged: map[string][]byte{}}
	recentRoot, err := orphan.change(ctx, "", Mutation{Key: "recent", Value: []byte("new")})
	if err != nil {
		t.Fatal(err)
	}
	if err := orphan.persist(ctx, recentRoot); err != nil {
		t.Fatal(err)
	}
	fence, err := store.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	db.dropDelete = true

	// when
	_, err = store.CollectTenantNodes(ctx, fence, "recover", 1)

	// then
	if !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("unconfirmed deletion was accepted: %v", err)
	}
	restarted := &TenantStore{db: db}
	if err := restarted.EndTenantCollection(ctx, fence); !errors.Is(err, ErrCollectionBatchPending) {
		t.Fatalf("restart lost the unfinished deletion journal: %v", err)
	}
	if _, err := restarted.CollectTenantNodes(ctx, fence, "other", 1); !errors.Is(err, ErrCollectionBatchPending) {
		t.Fatalf("another batch replaced the pending batch: %v", err)
	}
	if _, err := restarted.CollectTenantNodes(ctx, fence, "recover", 2); !errors.Is(err, ErrCollectionBatchChanged) {
		t.Fatalf("retry changed a reserved batch: %v", err)
	}
	db.loseDelete = true
	db.beforeDelete = func() { db.loseReply = true }
	receipt, err := restarted.CollectTenantNodes(ctx, fence, "recover", 1)
	if err != nil || receipt.Retired != 1 {
		t.Fatalf("retry did not reconcile physically deleted storage: %+v %v", receipt, err)
	}
	again, err := store.CollectTenantNodes(ctx, fence, "recover", 1)
	if err != nil || again != receipt {
		t.Fatalf("completed batch was not idempotent: %+v %v", again, err)
	}
	if _, err := store.CollectTenantNodes(ctx, fence, "recover", 2); !errors.Is(err, ErrCollectionBatchChanged) {
		t.Fatalf("completed receipt accepted a different batch limit: %v", err)
	}
	assertNode(t, reader, "task", "held by reader", true)
	if err := restarted.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(ctx); err != nil {
		t.Fatal(err)
	}
	assertNode(t, published, "task", "published", true)
	if _, found, err := db.readCollectionNode(ctx, "team", unneeded.head.root); err != nil || found {
		t.Fatalf("retired row remains: %v %v", found, err)
	}
	if _, found, err := db.readCollectionNode(ctx, "team", recentRoot); err != nil || !found {
		t.Fatalf("new orphan did not respect the watermark: %v %v", found, err)
	}
}

func TestScyllaCollectionRefusesToResumeAfterHeadDrift(t *testing.T) {
	// given
	ctx := t.Context()
	db := newCollectionTestBackend()
	store := &TenantStore{db: db}
	base, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	first, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("old")}})
	if err != nil {
		t.Fatal(err)
	}
	second, err := first.Apply(ctx, []Mutation{{Key: "task", Value: []byte("changed")}})
	if err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().UTC().Add(-time.Minute)
	key := memoryNodeKey{tenant: "team", ref: first.head.root}
	info := db.metadata[key]
	info.CreatedAt = cutoff.Add(-time.Second)
	db.metadata[key] = info
	fence, err := store.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	db.dropDelete = true
	if _, err := store.CollectTenantNodes(ctx, fence, "interrupted", 1); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("expected pending deletion: %v", err)
	}
	external := second.head
	external.revision++
	external.root = first.head.root
	if applied, err := db.compareHead(ctx, "team", second.head, external); err != nil || !applied {
		t.Fatalf("simulated out-of-band change: %v %v", applied, err)
	}

	// when
	_, err = store.CollectTenantNodes(ctx, fence, "interrupted", 1)

	// then
	if !errors.Is(err, ErrHeadChanged) {
		t.Fatalf("deletion resumed with a different tenant head: %v", err)
	}
	raw, err := db.readNode(ctx, "team", first.head.root)
	if err != nil || contentRef(raw) != first.head.root {
		t.Fatalf("the active root was deleted after drift: %v", err)
	}
}

func TestScyllaCollectionUsesPeerReceiptAfterConcurrentSelection(t *testing.T) {
	// given
	ctx := t.Context()
	db := newCollectionTestBackend()
	a, peer := &TenantStore{db: db}, &TenantStore{db: db}
	base, err := a.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	expired, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("orphan")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := expired.Apply(ctx, []Mutation{{Key: "task", Value: []byte("head")}}); err != nil {
		t.Fatal(err)
	}
	key := memoryNodeKey{tenant: "team", ref: expired.head.root}
	old := db.metadata[key]
	cutoff := time.Now().Add(-time.Minute)
	old.CreatedAt = cutoff.Add(-time.Second)
	db.metadata[key] = old
	fence, err := a.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	var receipt TenantCollectionReceipt
	db.beforeMetadata = func() {
		var err error
		receipt, err = peer.CollectTenantNodes(ctx, fence, "same-batch", 1)
		if err != nil {
			t.Fatal(err)
		}
	}

	// when
	first, err := a.CollectTenantNodes(ctx, fence, "same-batch", 1)

	// then
	if err != nil || first != receipt || first.Retired != 1 {
		t.Fatalf("concurrent reservation missed the original receipt: %+v %+v %v", first, receipt, err)
	}
}

func TestScyllaCollectionRejectsCorruptDeletionJournal(t *testing.T) {
	// given
	cutoff := time.Now().UTC().Add(-time.Minute)
	protectedRoot := contentRef([]byte("root protected by a reader"))
	head := contentRef([]byte("current head"))
	orphan := contentRef([]byte("orphan"))
	for _, scenario := range []struct {
		name    string
		corrupt func(*tenantProtectionState)
	}{
		{"missing collection fence", func(state *tenantProtectionState) { state.Collection = nil }},
		{"mismatched generation", func(state *tenantProtectionState) { state.Deletion.Generation++ }},
		{"invalid authority head", func(state *tenantProtectionState) { state.Deletion.HeadEpoch = 0 }},
		{"deletion of retained root", func(state *tenantProtectionState) { state.Deletion.Nodes[0].Ref = protectedRoot }},
		{"batch simultaneously completed and pending", func(state *tenantProtectionState) {
			state.CollectionReceipts = map[string]TenantCollectionReceipt{"batch": {BatchID: "batch", Generation: 1, Limit: 1, Retired: 1}}
		}},
		{"receipt with invalid count", func(state *tenantProtectionState) {
			state.CollectionReceipts = map[string]TenantCollectionReceipt{"batch": {BatchID: "batch", Generation: 1, Limit: 1, Retired: 2}}
			state.Deletion = nil
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			db := newCollectionTestBackend()
			fence := TenantCollectionFence{Tenant: "team", ID: "sweep", Generation: 1, Before: cutoff, Roots: []string{protectedRoot}}
			state := tenantProtectionState{Revision: 2, Collection: &fence,
				Deletion: &tenantCollectionBatch{ID: "batch", Generation: 1, HeadRevision: 1, HeadEpoch: 1, HeadRoot: head,
					Limit: 1, Nodes: []collectionNode{{Ref: orphan, Incarnation: "node-1", CreatedAt: cutoff.Add(-time.Second)}}}}
			scenario.corrupt(&state)
			durable, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			db.states["team"] = durable

			// when
			result, err := (&TenantStore{db: db}).CollectTenantNodes(t.Context(), fence, "batch", 1)

			// then
			if !errors.Is(err, ErrNodeIntegrity) || result != (TenantCollectionReceipt{}) {
				t.Fatalf("corrupt deletion proof was accepted: %+v %v", result, err)
			}
		})
	}
}

func TestScyllaCollectionRejectsMissingAuthorityOrInvalidBatchLimit(t *testing.T) {
	// given
	ctx := t.Context()
	store := &TenantStore{db: newCollectionTestBackend()}
	fence, err := store.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}

	// when and then
	if _, err := store.CollectTenantNodes(ctx, TenantCollectionFence{}, "batch", 1); !errors.Is(err, ErrCollectionFenceLost) {
		t.Fatalf("missing fence was accepted: %v", err)
	}
	if result, err := store.CollectTenantNodes(ctx, fence, "batch", maxCollectionBatch+1); err == nil || result != (TenantCollectionReceipt{}) {
		t.Fatalf("oversized batch was accepted: %+v %v", result, err)
	}
	legacyMock := &TenantStore{db: newProtectionTestBackend()}
	if result, err := legacyMock.CollectTenantNodes(ctx, fence, "batch", 1); err == nil || result != (TenantCollectionReceipt{}) {
		t.Fatalf("backend without conditional deletes supplied a receipt: %+v %v", result, err)
	}
}
