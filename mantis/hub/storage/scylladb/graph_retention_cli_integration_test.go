//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestLiveScyllaCodeGraphPrunesOnlyUnreferencedObjects(t *testing.T) {
	ctx := t.Context()
	backend, source, peer := liveRuntimeStores(t)
	project, _ := setupRuntimeFixture(t, source)
	ref := linkTestRepository(t, source, project)
	keyFile := testGraphKeyringFile(t)
	keys, err := storage.LoadContentKeys(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	blobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "objects")}
	source.graphBlobs, source.graphKeys = blobs, keys
	peer.graphBlobs, peer.graphKeys = blobs, keys
	previous := buildCodeGraphFixture(t, "KeepPreviousGraph")
	latest := buildCodeGraphFixture(t, "KeepCurrentGraph")
	publish := func(version int64, artifact codeindex.Artifact) (storage.GraphBuild, storage.GraphPublication) {
		t.Helper()
		if _, err := source.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, version, "main", []storage.RepositoryBranch{
			{Name: "main", Commit: artifact.Commit},
		}); err != nil {
			t.Fatal(err)
		}
		build, err := source.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, storage.GraphBuildInput{
			RepositoryRef: graphRepositoryRef(ref), ExpectedCommit: artifact.Commit, Profile: artifact.Profile,
		})
		if err != nil {
			t.Fatal(err)
		}
		published, err := source.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, graphArtifactBody(t, artifact))
		if err != nil || !published.Current {
			t.Fatalf("publish fixture graph: %v", err)
		}
		return build, published
	}
	_, history := publish(0, previous)
	build, current := publish(1, latest)
	oldRoot, err := peer.OpenSnapshot(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = oldRoot.Close(context.Background()) })
	lookup := func(snapshot Snapshot, id string) runtimeGraphObject {
		t.Helper()
		row, found, err := readRuntimeGraphSnapshot(ctx, snapshot, ref, id)
		if err != nil || !found {
			t.Fatalf("missing fixture object: %v", err)
		}
		return row.Object
	}
	directory := graphBlobDirectory(ref)
	old := lookup(oldRoot, current.Snapshot.ID)
	copyOfOld, err := blobs.Open(ctx, directory, old.Digest)
	if err != nil {
		t.Fatal(err)
	}
	oldBytes, err := io.ReadAll(copyOfOld)
	if err := errors.Join(err, copyOfOld.Close()); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Remove(ctx, directory, old.Digest); err != nil {
		t.Fatal(err)
	}
	body := graphArtifactBody(t, latest)
	if _, err := source.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, body); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, directory, old.Digest, oldBytes); err != nil {
		t.Fatal(err)
	}
	beforePrune, err := source.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	currentFile := lookup(beforePrune, current.Snapshot.ID)
	if currentFile.Digest == old.Digest {
		t.Fatal("repair did not create a distinct ciphertext")
	}
	orphan, err := source.stageGraphObject(ctx, ref, current.Snapshot.ID, body)
	if err != nil {
		t.Fatal(err)
	}
	recent, err := source.stageGraphObject(ctx, ref, current.Snapshot.ID, body)
	if err != nil {
		t.Fatal(err)
	}
	pathOf := func(object runtimeGraphObject) string {
		return filepath.Join(blobs.Directory, directory, object.Digest+".json")
	}
	unfinished := filepath.Join(blobs.Directory, directory, ".stage-interrupted")
	if err := os.WriteFile(unfinished, []byte("incomplete"), 0600); err != nil {
		t.Fatal(err)
	}
	age := time.Now().Add(-48 * time.Hour)
	for _, path := range []string{pathOf(old), pathOf(currentFile), pathOf(lookup(beforePrune, history.Snapshot.ID)), pathOf(orphan), unfinished} {
		if err := os.Chtimes(path, age, age); err != nil {
			t.Fatal(err)
		}
	}
	assertFile := func(path string, want bool) {
		t.Helper()
		_, err := os.Stat(path)
		if (want && err != nil) || (!want && !errors.Is(err, os.ErrNotExist)) {
			t.Fatalf("wrong file presence for %s: %v", filepath.Base(path), err)
		}
	}
	tool := buildGraphFixtureCLI(t)
	t.Setenv("MANTIS_OWNER_TOKEN", testOwnerBearer)
	cli := func(flags ...string) GraphPruneResult {
		t.Helper()
		args := []string{"db-scylla-prune-graphs", "-tenant", ref.Tenant, "-project", ref.Project}
		raw := runGraphBackupCLI(t, tool, backend.config, blobs.Directory, keyFile, append(args, flags...)...)
		var out GraphPruneResult
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode retention receipt: %v", err)
		}
		return out
	}
	preview := cli()
	if preview.Applied || preview.Candidates != 2 || preview.Removed != 0 || preview.ProtectedRoots != 2 {
		t.Fatalf("preview did not protect the previous root and count two orphans: %+v", preview)
	}
	assertFile(pathOf(orphan), true)
	assertFile(unfinished, true)
	request := GraphPruneInput{Apply: true, Operation: "retention-fixture", Limit: 64}
	_, err = peer.PruneProjectGraphs(ctx, project, testAgentBearer, request)
	assertRuntimeFault(t, err, "FORBIDDEN")
	shared, err := source.lockGraphUse(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	_, err = peer.PruneProjectGraphs(ctx, project, testOwnerBearer, request)
	closeErr := shared.Close()
	assertRuntimeFault(t, err, "CONFLICT")
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	freeze, err := source.BeginTenantWriteFreeze(ctx, ref.Tenant, "backup-in-progress")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.PruneProjectGraphs(ctx, project, testOwnerBearer, request); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("collection reached a frozen source: %v", err)
	}
	if err := source.EndTenantWriteFreeze(ctx, freeze); err != nil {
		t.Fatal(err)
	}
	// Persist the exact generation a terminated operator process would leave behind.
	fence, err := source.beginProjectGraphPrune(ctx, project, testOwnerBearer, request)
	if err != nil || fence.Generation == 0 {
		t.Fatalf("reserve a recoverable graph generation: %v", err)
	}
	if err := peer.EndTenantCollection(ctx, fence); !errors.Is(err, ErrCollectionFenceLost) {
		t.Fatalf("generic maintenance ended a graph generation: %v", err)
	}
	wrong := request
	wrong.Limit--
	if _, err := peer.PruneProjectGraphs(ctx, project, testOwnerBearer, wrong); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("a different request took over the graph generation: %v", err)
	}
	if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(project, testAgentBearer, "retention-fenced")); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("a competing session published into the frozen graph root: %v", err)
	}
	applied := cli("-apply", "-operation", request.Operation)
	if !applied.Applied || applied.Generation != fence.Generation || applied.Root != beforePrune.head.root || applied.Removed != 2 {
		t.Fatalf("CLI did not resume the same operation: %+v", applied)
	}
	assertFile(pathOf(orphan), false)
	assertFile(unfinished, false)
	assertFile(pathOf(old), true)
	assertFile(pathOf(recent), true)
	if err := oldRoot.Close(ctx); err != nil {
		t.Fatal(err)
	}
	applied = cli("-apply", "-operation", "after-pin-release")
	if applied.Removed != 1 || applied.Candidates != 1 {
		t.Fatalf("released root did not retire exactly its old ciphertext: %+v", applied)
	}
	assertFile(pathOf(old), false)
	for _, entry := range []codeindex.Artifact{previous, latest} {
		status, err := peer.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", entry.Commit)
		if err != nil || status.State != "ready" {
			t.Fatalf("retention changed a protected graph status: %v", err)
		}
		raw, err := peer.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status)
		if err != nil || !bytes.Equal(raw, graphArtifactBody(t, entry).Body) {
			t.Fatalf("retention changed protected graph bytes: %v", err)
		}
	}
	if state, err := peer.tenantProtection(ctx, ref.Tenant); err != nil || state.Collection != nil {
		t.Fatalf("collection did not release its durable generation: %v", err)
	}
	t.Log("CLI removed old orphan and staging objects, preserved active graph and pin-only ciphertext, and resumed the native generation")
}
