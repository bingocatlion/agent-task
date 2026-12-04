//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantPrunesGraphObjectsWithAvailableQuorum(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	ctx := t.Context()
	key, _ := setupRuntimeFixture(t, writer)
	ref := linkTestRepository(t, writer, key)
	blobs, keys := testGraphStorage(t)
	writer.graphBlobs, writer.graphKeys = blobs, keys
	peer.graphBlobs, peer.graphKeys = blobs, keys
	branch := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	build, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil {
		t.Fatal(err)
	}
	artifact := testGraphArtifact(t, build)
	publication, err := writer.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, artifact)
	if err != nil || !publication.Current {
		t.Fatalf("publish protected fixture: %v", err)
	}
	orphan, err := writer.stageGraphObject(ctx, ref, publication.Snapshot.ID, artifact)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(blobs.Directory, graphBlobDirectory(ref), orphan.Digest+".json")
	age := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(path, age, age); err != nil {
		t.Fatal(err)
	}
	request := GraphPruneInput{Apply: true, Operation: "resume-graph-retention", Limit: 1}
	fence, err := writer.beginProjectGraphPrune(ctx, key, testOwnerBearer, request)
	if err != nil {
		t.Fatal(err)
	}
	waitForFixtureReplicaStop(t)
	result, err := peer.PruneProjectGraphs(ctx, key, testOwnerBearer, request)
	if err != nil || result.Generation != fence.Generation || result.Candidates != 1 || result.Removed != 1 {
		t.Fatalf("available quorum could not resume the graph operation: %+v, %v", result, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired object still exists: %v", err)
	}
	readProtected := func(ctx context.Context, store *TenantStore) error {
		status, err := store.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", branch.Commit)
		if err != nil || status.Snapshot == nil || status.Snapshot.ID != publication.Snapshot.ID {
			return errors.Join(err, errors.New("the protected graph reference is unavailable"))
		}
		body, err := store.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status)
		if err != nil || !bytes.Equal(body, artifact.Body) {
			return errors.Join(err, errors.New("the protected graph content changed"))
		}
		return nil
	}
	if err := readProtected(ctx, peer); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		verify, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := readProtected(verify, writer); err != nil {
			t.Error(err)
		}
	})
	t.Log("The available quorum resumed graph collection and removed only the old unreferenced encrypted artifact")
}
