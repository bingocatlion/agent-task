// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage/graphblob"
)

func TestScyllaGraphPruneFailsClosedIfAPinnedRootIsMissing(t *testing.T) {
	ctx := t.Context()
	backend := newProtectionTestBackend()
	store := &TenantStore{db: backend}
	project, _ := setupRuntimeFixture(t, store)
	ref := linkTestRepository(t, store, project)
	store.graphBlobs, store.graphKeys = testGraphStorage(t)
	blobs := store.graphBlobs.(graphblob.Local)
	base, err := store.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(ctx, []Mutation{{Key: "fixture", Value: []byte("old head")}}); err != nil {
		t.Fatal(err)
	}
	old, err := store.OpenSnapshot(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = old.Close(context.Background()) })
	if _, err := old.Apply(ctx, []Mutation{{Key: "fixture", Value: []byte("next head")}}); err != nil {
		t.Fatal(err)
	}
	db := backend.memoryTenantBackend
	db.mu.Lock()
	delete(db.nodes, memoryNodeKey{tenant: project.Tenant, ref: old.head.root})
	db.mu.Unlock()
	content := []byte("unreferenced test object")
	digest, directory := contentRef(content), graphBlobDirectory(ref)
	if err := blobs.Put(ctx, directory, digest, content); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(blobs.Directory, directory, digest+".json")
	age := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(path, age, age); err != nil {
		t.Fatal(err)
	}
	in := GraphPruneInput{Apply: true, Limit: 1, Operation: "test-retention"}
	if _, err := store.PruneProjectGraphs(ctx, project, testOwnerBearer, in); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("a missing pinned root reached file deletion: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("unverified collection affected an object: %v", err)
	}
	state, err := store.tenantProtection(ctx, project.Tenant)
	if err != nil || state.Collection != nil {
		t.Fatalf("a known failure did not release the maintenance generation: %v", err)
	}
	if err := old.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if result, err := store.PruneProjectGraphs(ctx, project, testOwnerBearer, in); err != nil || result.Removed != 1 {
		t.Fatalf("a confirmed unreachable object could not be collected: %+v, %v", result, err)
	}
}
