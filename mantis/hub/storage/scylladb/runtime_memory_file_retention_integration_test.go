//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import "testing"

func TestLiveScyllaTenantMemoryFileRetentionWithAvailableQuorum(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	verifyMemoryFileRetention(t, writer, peer, func() { waitForFixtureReplicaStop(t) })
}
