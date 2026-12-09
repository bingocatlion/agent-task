//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestLiveScyllaTenantCollectionRetainsPinnedPackedEvents(t *testing.T) {
	backend, writer, peer := liveRuntimeStores(t)
	ctx := t.Context()
	key, _ := setupRuntimeFixture(t, writer)
	create := func(request string) {
		t.Helper()
		if _, err := writer.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, request)); err != nil {
			t.Fatal(err)
		}
	}
	blockRef := func(view Snapshot) string {
		t.Helper()
		blockKey := taskCreationEventBlockKey(key.Project, 0)
		_, ref, leaf, err := (nodeTree{snapshot: view}).walk(ctx, view.head.root, keyDigest(blockKey))
		if err != nil || !view.head.packed || leaf.Key != blockKey {
			t.Fatalf("find packed event block: %q, %v", leaf.Key, err)
		}
		return ref
	}
	create("packed-before-collection")
	pinned, err := peer.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pinned.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	firstRef := blockRef(pinned)
	create("packed-to-retire")
	intermediate, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	retiredRef := blockRef(intermediate)
	create("packed-current")
	current, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	currentRef := blockRef(current)
	retiredRow, found, err := backend.readCollectionNode(ctx, key.Tenant, retiredRef)
	if err != nil || !found || retiredRow.Incarnation == "" {
		t.Fatalf("missing intermediate block incarnation: %+v, %v", retiredRow, err)
	}
	cutoff := retiredRow.CreatedAt.Add(time.Millisecond)
	waitForDatabaseClock(t, peer, cutoff)
	fence, err := peer.BeginTenantCollection(ctx, key.Tenant, "collect-packed-events", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := writer.PlanProtectedTenantCollection(ctx, fence)
	if err != nil || !slices.Contains(plan.Candidates, retiredRef) || slices.Contains(plan.Candidates, firstRef) || slices.Contains(plan.Candidates, currentRef) {
		t.Fatalf("collection did not isolate the intermediate event block: %+v, %v", plan, err)
	}
	retired := 0
	for remaining := range slices.Chunk(plan.Candidates, maxCollectionBatch) {
		id := fmt.Sprintf("packed-collection-%d", retired)
		receipt, err := peer.CollectTenantNodes(ctx, fence, id, len(remaining))
		if err != nil || receipt.Retired != len(remaining) {
			t.Fatalf("finish packed node collection: %+v, %v", receipt, err)
		}
		if replay, err := writer.CollectTenantNodes(ctx, fence, id, len(remaining)); err != nil || replay != receipt {
			t.Fatalf("collection replay changed its receipt: %+v, %v", replay, err)
		}
		retired += receipt.Retired
	}
	if _, found, err := backend.readCollectionNode(ctx, key.Tenant, retiredRef); err != nil || found {
		t.Fatalf("obsolete packed block still exists: %v, %v", found, err)
	}
	for _, ref := range []string{firstRef, currentRef} {
		if _, found, err := backend.readCollectionNode(ctx, key.Tenant, ref); err != nil || !found {
			t.Fatalf("collection removed a readable packed block: %s, %v", ref, err)
		}
	}
	remaining, err := peer.PlanProtectedTenantCollection(ctx, fence)
	if err != nil || len(remaining.Candidates) != 0 {
		t.Fatalf("collection left expired nodes below the watermark: %+v, %v", remaining, err)
	}
	oldProject, err := projectRecord(ctx, pinned, key.Project)
	if err != nil {
		t.Fatal(err)
	}
	oldEvents, err := readProjectEvents(ctx, pinned, oldProject, 0, int(oldProject.Cursor))
	if err != nil || len(oldEvents) != 1 || oldEvents[0].Cursor != 1 {
		t.Fatalf("collection changed the pinned event stream: %+v, %v", oldEvents, err)
	}
	if err := peer.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	page, err := writer.ReadRuntimeProjectEvents(ctx, key, testAgentBearer, 0, true)
	if err != nil || len(page.Items) != 3 || !reflect.DeepEqual(page.Items[0], oldEvents[0]) || page.Next != 3 {
		t.Fatalf("collection changed the current event stream: %+v, %v", page, err)
	}
	t.Logf("Packed block collection watermark=%s reachable=%d retired=%d retained_recent=%d pending=%d",
		cutoff.UTC().Format(time.RFC3339Nano), plan.Reachable, retired, remaining.RetainedRecent, len(remaining.Candidates))
}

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
