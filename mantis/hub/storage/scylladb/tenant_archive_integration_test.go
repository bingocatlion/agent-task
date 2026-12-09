//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestLiveScyllaTenantRestoresFrozenArchiveWithAvailableQuorum(t *testing.T) {
	_, source, reader := liveRuntimeStores(t)
	_, target, targetReader := liveRuntimeStores(t)
	ctx := t.Context()
	project, _ := setupRuntimeFixture(t, source)
	tenant := project.Tenant
	creation := taskBatch(project, testAgentBearer, "frozen-packed-task")
	created, err := source.CreateRuntimeTasks(ctx, creation)
	if err != nil || len(created) != 1 {
		t.Fatalf("create packed task fixture: %+v, %v", created, err)
	}
	ref := linkTestRepository(t, source, project)
	source.graphBlobs, source.graphKeys = testGraphStorage(t)
	reader.graphBlobs, reader.graphKeys = source.graphBlobs, source.graphKeys
	target.graphBlobs = graphblob.Local{Directory: filepath.Join(t.TempDir(), "restored-objects")}
	target.graphKeys = source.graphKeys
	targetReader.graphBlobs, targetReader.graphKeys = target.graphBlobs, target.graphKeys
	branch := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	if _, err := source.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	build, err := source.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil {
		t.Fatal(err)
	}
	artifact := testGraphArtifact(t, build)
	if published, err := source.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, artifact); err != nil || !published.Current {
		t.Fatalf("publish frozen graph fixture: %v", err)
	}
	base, err := source.Read(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	frozen, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("ready")}, {Key: "receipt", Value: []byte("approved")}})
	if err != nil {
		t.Fatal(err)
	}
	expectedEvents, err := source.ReadRuntimeProjectEvents(ctx, project, testAgentBearer, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	fence, err := source.BeginTenantWriteFreeze(ctx, tenant, "backup")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		verify, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		view, err := targetReader.Read(verify, tenant)
		if err != nil || view.head.root != frozen.head.root || !view.head.packed {
			t.Errorf("destination could not read the restored root after replica recovery: %v", err)
		}
	})
	waitForFixtureReplicaStop(t)
	archive, err := reader.ExportFrozenTenantArchive(ctx, fence)
	if err != nil || archive.Root != frozen.head.root || archive.FormatVersion != packedGraphTenantArchiveFormat || len(archive.GraphObjects) != 1 {
		t.Fatalf("available quorum could not export the frozen graph: %v", err)
	}
	encoded, err := json.Marshal(archive)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "tenant-archive.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var saved TenantArchive
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	damaged := saved
	damaged.Nodes = damaged.Nodes[:len(damaged.Nodes)-1]
	if _, err := target.RestoreTenantArchive(ctx, damaged); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("an incomplete backup reached restore: %v", err)
	}
	restored, err := target.RestoreTenantArchive(ctx, saved)
	if err != nil || restored.head.root != frozen.head.root || restored.head.epoch != frozen.head.epoch+1 || !restored.head.packed {
		t.Fatalf("available quorum did not publish a new storage epoch: %v", err)
	}
	if repeated, err := targetReader.RestoreTenantArchive(ctx, saved); err != nil || !sameTenantHeadPosition(restored.head, repeated.head) {
		t.Fatalf("a second session did not return the same restore: %v", err)
	}
	assertNode(t, restored, "task", "ready", true)
	assertNode(t, restored, "receipt", "approved", true)
	replayed, err := targetReader.CreateRuntimeTasks(ctx, creation)
	if err != nil || len(replayed) != 1 || replayed[0].ID != created[0].ID || replayed[0].Version != created[0].Version {
		t.Fatalf("restored original packed receipt changed: %+v, %v", replayed, err)
	}
	events, err := target.ReadRuntimeProjectEvents(ctx, project, testAgentBearer, 0, true)
	if err != nil || !reflect.DeepEqual(events, expectedEvents) {
		t.Fatalf("restore or replay changed the event stream: %+v, %v", events, err)
	}
	status, err := targetReader.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", branch.Commit)
	if err != nil || status.Snapshot == nil {
		t.Fatalf("restored graph metadata unavailable: %v", err)
	}
	body, err := targetReader.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status)
	if err != nil || !bytes.Equal(body, artifact.Body) {
		t.Fatalf("available quorum lost the restored graph object: %v", err)
	}
	t.Log("The available quorum restored the format 4 archive, original packed receipt, event stream and encrypted graph object")
}
