//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"path/filepath"
	"testing"
)

func TestLiveScyllaTenantReplaysKnowledgeRetentionWithGraphStorageOffline(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	verifyKnowledgeRetentionReplayWithGraphStorageOffline(t, writer, peer)
}

func TestLiveScyllaTenantResumesKnowledgeRetentionWithAvailableQuorum(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	key, ref, file, blobs, protected, orphans := setupKnowledgeRetentionFixture(t, writer, peer)
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply = true
	work := reserveKnowledgeRetentionFixture(t, writer, key, in)
	fence, err := writer.beginProjectGraphMaintenance(t.Context(), key, testOwnerBearer,
		GraphPruneInput{Operation: work.Operation, Before: work.Before, Limit: work.Limit, Apply: true}, true)
	if err != nil || fence.Generation == 0 || !fence.Knowledge {
		t.Fatalf("persist interrupted graph generation = %+v, %v", fence, err)
	}
	waitForFixtureReplicaStop(t)
	// A restarted server must be able to bootstrap and accept the Owner's retry.
	if err := peer.BootstrapRuntimeOwner(t.Context(), key.Tenant, testOwnerBearer); err != nil {
		t.Fatalf("bootstrap while recovering an abandoned graph generation: %v", err)
	}
	if actor, err := peer.AuthenticateRuntime(t.Context(), key.Tenant, testOwnerBearer); err != nil || !actor.Owner {
		t.Fatalf("authenticate Owner after server restart: %+v, %v", actor, err)
	}
	removed := filepath.Join(blobs.Directory, work.Graphs[0].Directory, work.Graphs[0].Name)
	assertKnowledgeRetention(t, peer, key, ref, file, protected, orphans, in, removed)
}
