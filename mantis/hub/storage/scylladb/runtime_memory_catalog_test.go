// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaMemoryCatalogScopesCursorAndSearch(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	_, keys := testGraphStorage(t)
	writer, peer := &TenantStore{db: db, contentKeys: keys}, &TenantStore{db: db, contentKeys: keys}
	key, other := setupRuntimeFixture(t, writer)
	root, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	db.memoryTenantBackend.leaseNow = root.head.committedAt.Add(time.Second)

	alpha := putCatalogMemory(t, writer, key, "project", "", "repair/alpha", "ABCD exact match", testAgentBearer)
	beta := putCatalogMemory(t, writer, key, "project", "", "repair/beta", "abc elsewhere bcd", testAgentBearer)
	putCatalogMemory(t, writer, key, "agent", "agent", "repair/private", "private ABCD instructions", testAgentBearer)
	putCatalogMemory(t, writer, key, "file", "", "repair/workspace", "file ABCD instructions", testOwnerBearer)
	putCatalogMemory(t, writer, other, "project", "", "repair/hidden", "other project ABCD instructions", testOwnerBearer)
	observer := storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: testOwnerBearer, Credential: "catalog-observer-token",
		ID: "observer", Name: "Catalog Observer", Scope: "read"}
	if _, _, err := writer.CreateRuntimeAgent(ctx, observer); err != nil {
		t.Fatal(err)
	}

	filter := storage.MemoryCatalogFilter{KeyPrefix: "repair/", Limit: 1}
	assertCatalogMemoryKeys(t, peer, key, observer.Credential, filter, alpha.Key)
	filter.After = &storage.MemoryCatalogAnchor{Time: alpha.Created.UnixMilli(), Scope: alpha.Scope, Key: alpha.Key}
	assertCatalogMemoryKeys(t, writer, key, observer.Credential, filter, beta.Key)
	assertCatalogMemoryKeys(t, peer, key, observer.Credential, storage.MemoryCatalogFilter{SearchText: "AbCd"}, alpha.Key)
	assertCatalogMemoryKeys(t, peer, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "abcd"}, "repair/private", alpha.Key)
	assertCatalogMemoryKeys(t, writer, key, testOwnerBearer, storage.MemoryCatalogFilter{Scope: "file", IncludeFiles: true}, "repair/workspace")
	err = peer.WalkRuntimeMemoryCatalog(ctx, key, observer.Credential, storage.MemoryCatalogFilter{Scope: "file", IncludeFiles: true},
		func(storage.RuntimeMemoryRecord) (bool, error) {
			t.Fatal("unauthorized file was visited")
			return false, nil
		})
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = peer.RebuildRuntimeMemorySearch(ctx, key, testAgentBearer)
	assertRuntimeFault(t, err, "FORBIDDEN")

	current, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	projection, found, err := record[memorySearchProjection](ctx, current, memorySearchKey(alpha.MemoryRef))
	if err != nil || !found || !projection.Complete || len(projection.Terms) == 0 {
		t.Fatalf("search was not projected with the memory write: %v", err)
	}
	if _, err := current.Apply(ctx, []Mutation{{Key: memorySearchKey(alpha.MemoryRef), Delete: true}}); err != nil {
		t.Fatal(err)
	}
	assertCatalogMemoryKeys(t, peer, key, observer.Credential, storage.MemoryCatalogFilter{SearchText: "abcd"}, alpha.Key)
	if report, err := peer.RebuildRuntimeMemorySearch(ctx, key, testOwnerBearer); err != nil || report.Indexed != 2 {
		t.Fatalf("rebuild did not restore both shared search projections: %+v, %v", report, err)
	}

	deletion := storage.RuntimeMemoryDelete{MemoryRef: alpha.MemoryRef, ExpectedVersion: 1, RequestID: "delete-alpha", InputSHA256: strings.Repeat("a", 64)}
	deletion.Version = 0
	if _, err := writer.DeleteRuntimeMemory(ctx, key, testAgentBearer, deletion); err != nil {
		t.Fatal(err)
	}
	assertCatalogMemoryKeys(t, peer, key, observer.Credential, storage.MemoryCatalogFilter{SearchText: "abcd"})
	assertCatalogMemoryKeys(t, peer, key, observer.Credential, storage.MemoryCatalogFilter{}, beta.Key)
}

func TestScyllaMemoryCatalogRebuildsFromLegacyAuthoritativeHeads(t *testing.T) {
	ctx := t.Context()
	_, keys := testGraphStorage(t)
	store := &TenantStore{db: newProtectionTestBackend(), contentKeys: keys}
	key, _ := setupRuntimeFixture(t, store)
	first := putCatalogMemory(t, store, key, "project", "", "legacy/body", "legacy searchable repair", testAgentBearer)
	view, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	project, err := projectRecord(ctx, view, key.Project)
	if err != nil {
		t.Fatal(err)
	}
	project.MemoryCatalogReady = false
	body, err := json.Marshal(project)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := view.Apply(ctx, []Mutation{
		{Key: "project/" + key.Project, Value: body},
		{Key: memoryCatalogKey(key.Project), Delete: true},
		{Key: memoryCatalogBucketKey(key.Project, memoryCatalogBucket(first.MemoryRef)), Delete: true},
		{Key: memorySearchKey(first.MemoryRef), Delete: true},
	}); err != nil {
		t.Fatal(err)
	}
	assertCatalogMemoryKeys(t, store, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "searchable"}, first.Key)
	putCatalogMemory(t, store, key, "project", "", "legacy/second", "new memory", testAgentBearer)
	assertCatalogMemoryKeys(t, store, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "searchable"}, first.Key)
	view, err = store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	project, err = projectRecord(ctx, view, key.Project)
	if err != nil || !project.MemoryCatalogReady {
		t.Fatalf("first post-upgrade mutation did not publish the recovered directory: %+v, %v", project, err)
	}
}

func putCatalogMemory(t *testing.T, store *TenantStore, project storage.ProjectKey, scope, owner, id, body, bearer string) storage.RuntimeMemoryRecord {
	t.Helper()
	ref := storage.MemoryRef{Project: project.Project, Scope: scope, Owner: owner, Key: id}
	out, err := store.PutRuntimeMemory(t.Context(), project, bearer, storage.RuntimeMemoryWrite{MemoryRef: ref, Body: body})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func assertCatalogMemoryKeys(t *testing.T, store *TenantStore, key storage.ProjectKey, bearer string, filter storage.MemoryCatalogFilter, want ...string) {
	t.Helper()
	var got []string
	err := store.WalkRuntimeMemoryCatalog(t.Context(), key, bearer, filter, func(row storage.RuntimeMemoryRecord) (bool, error) {
		got = append(got, row.Key)
		return true, nil
	})
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("catalog keys %v, want %v, error %v", got, want, err)
	}
}
