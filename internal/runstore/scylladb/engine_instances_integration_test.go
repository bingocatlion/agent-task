// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"slices"
	"testing"
	"time"

	"agentflow/internal/runstore"
)

func TestScyllaExecutionEngineInstancesUseServerTTLAndIndependentReaders(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	left, err := OpenEngineInstancesRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	right, err := OpenEngineInstancesRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	api := runstore.Instance{InstanceID: "scylla-fixture-api", Role: "api", ControlURL: "https://api.fixture/"}
	if err := left.HeartbeatInstance(ctx, api, time.Minute); err != nil {
		t.Fatal(err)
	}
	if right.HasLiveWorker() || right.EngineInstanceControlURL(api.InstanceID) != "https://api.fixture" {
		t.Fatal("API registration was not visible or incorrectly counted as a worker")
	}
	const host = "scylla-fixture-host"
	live := runstore.Instance{InstanceID: "scylla-fixture-worker", Role: "worker", WorkspaceHost: host, ControlURL: "https://worker.fixture/"}
	if err := left.HeartbeatInstance(ctx, live, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if found, err := right.HasLiveInstance(ctx, live.InstanceID); err != nil || !found ||
		!right.WorkspaceHostAlive(host) || !slices.Equal(right.LiveWorkerControlURLs(), []string{"https://worker.fixture"}) {
		t.Fatalf("independent reader could not see the live worker: found=%t err=%v", found, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		found, err := right.HasLiveInstance(ctx, live.InstanceID)
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ScyllaDB did not expire the worker heartbeat")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if right.HasLiveWorker() || right.WorkspaceHostAlive(host) || right.WorkspaceHostControlURL(host) != "" ||
		right.EngineInstanceControlURL(api.InstanceID) != "https://api.fixture" {
		t.Fatal("expired worker retained liveness or disturbed another instance")
	}
	if err := left.HeartbeatInstance(ctx, live, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := left.DeleteEngineInstance(live.InstanceID); err != nil {
		t.Fatal(err)
	}
	if found, err := right.HasLiveInstance(ctx, live.InstanceID); err != nil || found {
		t.Fatalf("the independent reader still saw a deleted heartbeat: found=%t err=%v", found, err)
	}
	unavailable := &EngineInstancesRepo{session: peer, table: qualifiedTable(keyspace, "missing_fixture_registry")}
	if !unavailable.WorkspaceHostAlive(host) || unavailable.HasLiveWorker() {
		t.Fatal("unknown storage liveness was mistaken for a confirmed dead host or a ready worker")
	}
}
