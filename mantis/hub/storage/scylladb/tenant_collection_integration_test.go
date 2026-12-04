//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestLiveScyllaTenantCollectionProtectsReadersAndResumesDeletion(t *testing.T) {
	staging, writer, peer := liveRuntimeStores(t)
	ctx := t.Context()
	const tenant = "collection"
	base, err := writer.Read(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("pinned")}}); err != nil {
		t.Fatal(err)
	}
	reader, err := peer.OpenSnapshot(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reader.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	retired, err := reader.Apply(ctx, []Mutation{{Key: "task", Value: []byte("retired")}})
	if err != nil {
		t.Fatal(err)
	}
	catalog := staging.cqlCatalog
	oldRow, exists, err := catalog.readCollectionNode(ctx, tenant, retired.head.root)
	if err != nil || !exists || oldRow.Incarnation == "" {
		t.Fatalf("intermediate root is missing a native incarnation: %+v, %v", oldRow, err)
	}
	staging.before = func(_, _ tenantHead) {
		_, err := peer.BeginTenantCollection(ctx, tenant, "while-staged", oldRow.CreatedAt)
		if !errors.Is(err, ErrTenantWritesInFlight) {
			t.Fatalf("collector did not respect the staged write: %v", err)
		}
	}
	// Read through the instrumented session so the next Apply pauses before its real head CAS.
	latest, err := writer.Read(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	current, err := latest.Apply(ctx, []Mutation{{Key: "task", Value: []byte("current")}})
	if err != nil || !staging.compared || !staging.applied {
		t.Fatalf("could not publish after rejecting maintenance: %v", err)
	}
	currentReader, err := peer.OpenSnapshot(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := currentReader.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	cutoff := oldRow.CreatedAt.Add(time.Millisecond)
	waitForDatabaseClock(t, peer, cutoff)
	fence, err := peer.BeginTenantCollection(ctx, tenant, "collect", cutoff)
	if err != nil || !slices.Contains(fence.Roots, reader.head.root) {
		t.Fatalf("collection failed to capture the remote reader pin: %+v, %v", fence, err)
	}
	if _, err := current.Apply(ctx, []Mutation{{Key: "another", Value: []byte("unsafe")}}); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("a write bypassed the maintenance fence: %v", err)
	}
	if _, err := peer.OpenSnapshot(ctx, tenant); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("a new reader bypassed the maintenance fence: %v", err)
	}
	assertNode(t, reader, "task", "pinned", true)
	plan, err := peer.PlanProtectedTenantCollection(ctx, fence)
	if err != nil || !slices.Equal(plan.Candidates, []string{retired.head.root}) {
		t.Fatalf("collector did not isolate the unreferenced old node: %+v, %v", plan, err)
	}
	interrupted := &TenantStore{db: &interruptCollectionBackend{cqlCatalog: catalog}}
	if _, err := interrupted.CollectTenantNodes(ctx, fence, "batch", 1); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("unconfirmed deletion discarded its retry journal: %v", err)
	}
	if err := peer.EndTenantCollection(ctx, fence); !errors.Is(err, ErrCollectionBatchPending) {
		t.Fatalf("a second session could end the fence before retry: %v", err)
	}
	receipt, err := peer.CollectTenantNodes(ctx, fence, "batch", 1)
	if err != nil || receipt.Retired != 1 {
		t.Fatalf("second session did not complete the reserved deletion: %+v, %v", receipt, err)
	}
	replayed, err := writer.CollectTenantNodes(ctx, fence, "batch", 1)
	if err != nil || !reflect.DeepEqual(replayed, receipt) {
		t.Fatalf("replay changed the completed receipt: %+v, %v", replayed, err)
	}
	if _, exists, err := catalog.readCollectionNode(ctx, tenant, retired.head.root); err != nil || exists {
		t.Fatalf("retired node still exists: %v, %v", exists, err)
	}
	assertNode(t, reader, "task", "pinned", true)
	assertNode(t, currentReader, "task", "current", true)
	if err := peer.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	recreated, err := current.Apply(ctx, []Mutation{{Key: "task", Value: []byte("retired")}})
	if err != nil || recreated.head.root != retired.head.root {
		t.Fatalf("could not recreate the original node address: %v", err)
	}
	if deleted, err := catalog.deleteCollectionNode(ctx, tenant, oldRow); err != nil || deleted {
		t.Fatalf("native LWT deleted a replacement using an old incarnation: %v, %v", deleted, err)
	}
	assertNode(t, recreated, "task", "retired", true)
}

type interruptCollectionBackend struct{ *cqlCatalog }

func (db *interruptCollectionBackend) deleteCollectionNode(context.Context, string, collectionNode) (bool, error) {
	return false, errors.New("fixture interrupted native deletion before sending the CQL request")
}
