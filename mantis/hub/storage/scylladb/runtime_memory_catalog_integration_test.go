//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantMemoryCatalogWithAvailableQuorum(t *testing.T) {
	ctx := t.Context()
	_, writer, peer := liveRuntimeStores(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	key, _ := setupRuntimeFixture(t, writer)
	prior := putCatalogMemory(t, writer, key, "project", "", "repair/original", "quorum legacy repair procedure", testAgentBearer)
	putCatalogMemory(t, writer, key, "agent", "agent", "repair/private", "quorum private repair notes", testAgentBearer)
	assertCatalogMemoryKeys(t, peer, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "legacy repair"}, prior.Key)

	path := filepath.Join(t.TempDir(), "rotated-keyring.json")
	const ring = `{"active":"rotated","keys":{"fixture":"YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE=","rotated":"YmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmI="}}`
	if err := os.WriteFile(path, []byte(ring), 0o600); err != nil {
		t.Fatal(err)
	}
	rotated, err := storage.LoadContentKeys(path)
	if err != nil {
		t.Fatal(err)
	}

	waitForFixtureReplicaStop(t)
	peer.contentKeys = rotated
	// A rotated key invalidates the old candidate projection but can still
	// decrypt and verify the original revision under the retained read key.
	assertCatalogMemoryKeys(t, peer, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "legacy repair"}, prior.Key)
	if report, err := peer.RebuildRuntimeMemorySearch(ctx, key, testOwnerBearer); err != nil || report.Indexed != 1 {
		t.Fatalf("rebuild shared search after key rotation: %+v, %v", report, err)
	}
	view, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	projection, found, err := record[memorySearchProjection](ctx, view, memorySearchKey(prior.MemoryRef))
	if err != nil || !found || projection.KeyID != rotated.ActiveID() || projection.Version != prior.Version {
		t.Fatalf("peer did not observe the rebuilt search index: %+v, %v", projection, err)
	}
	assertCatalogMemoryKeys(t, writer, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "legacy repair"}, prior.Key)

	writer.contentKeys = rotated
	ref := prior.MemoryRef
	ref.Version = 0
	current, err := writer.PutRuntimeMemory(ctx, key, testAgentBearer, storage.RuntimeMemoryWrite{
		MemoryRef: ref, ExpectedVersion: &prior.Version, Body: "quorum current repair procedure", RequestID: "quorum-memory-update",
	})
	if err != nil || current.Version != prior.Version+1 {
		t.Fatalf("publish new memory version across available replicas: %+v, %v", current, err)
	}
	assertCatalogMemoryKeys(t, peer, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "legacy repair"})
	assertCatalogMemoryKeys(t, peer, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "current repair"}, prior.Key)
	if _, err := peer.DeleteRuntimeMemory(ctx, key, testAgentBearer, storage.RuntimeMemoryDelete{
		MemoryRef: ref, ExpectedVersion: current.Version, RequestID: "quorum-memory-delete", InputSHA256: strings.Repeat("c", 64),
	}); err != nil {
		t.Fatal(err)
	}
	assertCatalogMemoryKeys(t, writer, key, testAgentBearer, storage.MemoryCatalogFilter{SearchText: "current repair"})
	t.Log("Memory listing, search rebuild, key rotation and deletion preserved visibility across native CQL sessions")
}
