package repo

import (
	"testing"
	"time"

	"agentflow/internal/runstore"
)

func TestEngineInstanceHeartbeatLookupAndExpiry(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	testEngineInstanceRegistry(t, s)
}

func testEngineInstanceRegistry(t *testing.T, s *Store) {
	t.Helper()
	var registry runstore.InstanceRegistry = s.EngineInstancesRepo
	if got := registry.EngineInstanceControlURL("worker-a"); got != "" {
		t.Fatalf("empty registry URL = %q", got)
	}
	if err := registry.HeartbeatEngineInstance(runstore.Instance{InstanceID: "worker-a", Role: "worker", ControlURL: "http://worker-a:8081/", WorkspaceHost: "host-a"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := registry.HeartbeatEngineInstance(runstore.Instance{InstanceID: "worker-b", Role: "all", ControlURL: "http://worker-b:8081", WorkspaceHost: "host-b"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := registry.HeartbeatEngineInstance(runstore.Instance{InstanceID: "api-only", Role: "api", ControlURL: "http://api:8081", WorkspaceHost: "api-host"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if got := registry.EngineInstanceControlURL("worker-a"); got != "http://worker-a:8081" {
		t.Fatalf("live URL = %q", got)
	}
	if url := registry.WorkspaceHostControlURL("host-a"); !registry.WorkspaceHostAlive("host-a") || url != "http://worker-a:8081" {
		t.Fatalf("live workspace was not routed to its host: %q", url)
	}
	if urls := registry.LiveWorkerControlURLs(); len(urls) != 2 || registry.WorkspaceHostAlive("api-host") {
		t.Fatalf("API-only transport should not affect worker routing: %v", urls)
	}
	if err := s.DB.Model(&engineInstanceRow{}).Where("instance_id = ?", "worker-a").Update("lease_until", time.Now().UTC().Add(-time.Minute)).Error; err != nil {
		t.Fatal(err)
	}
	if got := registry.EngineInstanceControlURL("worker-a"); got != "" || registry.WorkspaceHostAlive("host-a") {
		t.Fatalf("expired worker %q is still routable", got)
	}
	if err := registry.HeartbeatEngineInstance(runstore.Instance{InstanceID: "worker-a", Role: "worker", ControlURL: "http://new-worker:8081", WorkspaceHost: "host-a"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if url := registry.WorkspaceHostControlURL("host-a"); url != "http://new-worker:8081" {
		t.Fatalf("renewal didn't replace the address: %q", url)
	}
	for _, id := range []string{"worker-a", "worker-b"} {
		if err := registry.DeleteEngineInstance(id); err != nil {
			t.Fatal(err)
		}
		if url := registry.EngineInstanceControlURL(id); url != "" {
			t.Fatalf("deleted worker kept URL %q", url)
		}
	}
	if registry.HasLiveWorker() {
		t.Fatal("API-only registration should not supply worker capacity")
	}
}
