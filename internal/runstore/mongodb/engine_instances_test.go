// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoEngineInstancesLivenessAndControlURLs(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	instances, err := OpenEngineInstancesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if instances.HasLiveWorker() || instances.WorkspaceHostAlive("absent") || instances.EngineInstanceControlURL("absent") != "" {
		t.Fatal("empty registry reported an active instance")
	}
	if err := instances.HeartbeatEngineInstance(runstore.Instance{InstanceID: "invalid"}, 0); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("nonpositive lease: %v", err)
	}
	beat := func(id, role, host, controlURL string) {
		t.Helper()
		if err := instances.HeartbeatEngineInstance(runstore.Instance{
			InstanceID: id, Role: role, ControlURL: controlURL, WorkspaceHost: host,
		}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	const workerURL = "http://127.0.0.1:9140"
	const otherURL = "http://127.0.0.1:9141"
	beat("worker-a", " worker ", " host-a ", " "+workerURL+"/ ")
	beat("worker-duplicate", "all", "host-b", workerURL)
	beat("api", "api", "host-api", otherURL)
	if !instances.HasLiveWorker() || !instances.WorkspaceHostAlive(" host-a ") || instances.WorkspaceHostAlive("host-api") ||
		instances.EngineInstanceControlURL("worker-a") != workerURL || instances.EngineInstanceControlURL("api") != otherURL {
		t.Fatal("worker/API eligibility or URL normalization mismatch")
	}
	if got := instances.LiveWorkerControlURLs(); !slices.Equal(got, []string{workerURL}) {
		t.Fatalf("worker URLs were not deduplicated: %v", got)
	}
	// Exercise host routing deterministically even if both heartbeats occurred
	// in the same MongoDB millisecond.
	beat("worker-new", "worker", "host-a", otherURL)
	past := setFields(bson.D{{Key: "heartbeat_at", Value: time.Now().Add(-time.Minute)}})
	if _, err := db.Collection(engineInstances).UpdateOne(ctx, idFilter("worker-a"), past); err != nil {
		t.Fatal(err)
	}
	if got := instances.WorkspaceHostControlURL("host-a"); got != otherURL {
		t.Fatalf("host did not select newest worker: %q", got)
	}
	lapsed := setFields(bson.D{{Key: "lease_until", Value: time.Now().Add(-time.Minute)}})
	if _, err := db.Collection(engineInstances).UpdateMany(ctx, bson.D{{Key: "role", Value: bson.D{{Key: "$ne", Value: "api"}}}}, lapsed); err != nil {
		t.Fatal(err)
	}
	if instances.HasLiveWorker() || instances.WorkspaceHostAlive("host-a") || instances.WorkspaceHostControlURL("host-a") != "" ||
		instances.EngineInstanceControlURL("worker-a") != "" || len(instances.LiveWorkerControlURLs()) != 0 {
		t.Fatal("expired records remained routable")
	}
	beat("worker-a", "worker", "host-a", workerURL)
	if err := instances.DeleteEngineInstance("worker-a"); err != nil {
		t.Fatal(err)
	}
	if instances.HasLiveWorker() || instances.WorkspaceHostAlive("host-a") {
		t.Fatal("withdrawn worker remained routable")
	}

	disconnected, err := mongo.Connect(options.Client())
	if err != nil {
		t.Fatal(err)
	}
	if err := disconnected.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}
	unreachable := &EngineInstancesRepo{db: disconnected.Database("registry_unavailable_fixture")}
	if !unreachable.WorkspaceHostAlive("host-a") || unreachable.HasLiveWorker() ||
		unreachable.WorkspaceHostControlURL("host-a") != "" || len(unreachable.LiveWorkerControlURLs()) != 0 {
		t.Fatal("storage outage lost the workspace bind or invented a live control endpoint")
	}
}
