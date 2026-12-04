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
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestScyllaGraphPublishesEncryptedHistoryWithoutPromotingLateBuilds(t *testing.T) {
	db, writer, project, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	blobs, keys := testGraphStorage(t)
	writer.graphBlobs, writer.graphKeys = blobs, keys
	peer.graphBlobs, peer.graphKeys = blobs, keys
	ctx := t.Context()
	ref := linkTestRepository(t, writer, project)
	main := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	dev := storage.RepositoryBranch{Name: "feature/checkout", Commit: strings.Repeat("b", 40)}
	if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, main.Name, []storage.RepositoryBranch{main, dev}); err != nil {
		t.Fatal(err)
	}
	input := graphTestInput(ref)
	base, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, input)
	if err != nil {
		t.Fatal(err)
	}
	baseArtifact := testGraphArtifact(t, base)
	if published, err := writer.PublishRuntimeGraph(ctx, ref, testOwnerBearer, base, baseArtifact); err != nil || !published.Current {
		t.Fatalf("publish baseline graph: %+v, %v", published, err)
	}
	main.Commit = strings.Repeat("c", 40)
	if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 1, main.Name, []storage.RepositoryBranch{main, dev}); err != nil {
		t.Fatal(err)
	}
	delayed, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, input)
	if err != nil {
		t.Fatal(err)
	}
	main.Commit = strings.Repeat("d", 40)
	if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 2, main.Name, []storage.RepositoryBranch{main, dev}); err != nil {
		t.Fatal(err)
	}
	head, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, input)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := peer.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", "")
	if err != nil || !pending.Stale || pending.State != "building" || pending.Snapshot == nil || pending.Snapshot.Commit != base.Commit {
		t.Fatalf("building head lost its prior baseline: %+v, %v", pending, err)
	}
	headArtifact := testGraphArtifact(t, head)
	activated, err := peer.PublishRuntimeGraph(ctx, ref, testOwnerBearer, head, headArtifact)
	if err != nil || !activated.Current {
		t.Fatalf("publish current graph: %+v, %v", activated, err)
	}
	history, err := writer.PublishRuntimeGraph(ctx, ref, testOwnerBearer, delayed, testGraphArtifact(t, delayed))
	if err != nil || history.Current || history.Snapshot.Commit != delayed.Commit {
		t.Fatalf("late graph publication replaced the current pointer: %+v, %v", history, err)
	}
	current, err := writer.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", "")
	if err != nil || current.State != "ready" || current.Stale || current.Snapshot == nil || current.Snapshot.ID != activated.Snapshot.ID {
		t.Fatalf("current default baseline changed after late publication: %+v, %v", current, err)
	}
	body, err := peer.RuntimeGraphArtifact(ctx, ref, testAgentBearer, current)
	if err != nil || !bytes.Equal(body, headArtifact.Body) {
		t.Fatalf("read current graph: %v", err)
	}
	old, err := peer.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", delayed.Commit)
	if err != nil || old.State != "ready" || old.Snapshot == nil || old.Snapshot.ID != history.Snapshot.ID {
		t.Fatalf("historical graph was not indexed: %+v, %v", old, err)
	}
	if _, err := writer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, storage.RuntimeRefPolicy{
		Mode: "restricted", Grants: map[string][]string{"agent": {dev.Name}},
	}); err != nil {
		t.Fatal(err)
	}
	hidden, err := peer.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", delayed.Commit)
	if err != nil || hidden.State != "not_indexed" || hidden.Snapshot != nil {
		t.Fatalf("restricted history revealed a hidden branch: %+v, %v", hidden, err)
	}
	body, err = peer.RuntimeGraphArtifact(ctx, ref, testAgentBearer, current)
	assertRuntimeFault(t, err, "FORBIDDEN")
	if body != nil {
		t.Fatal("stale graph authorization released bytes")
	}
	if _, err := writer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, storage.RuntimeRefPolicy{Version: 1, Mode: "project"}); err != nil {
		t.Fatal(err)
	}
	peer.graphBlobs = graphReadHook{Local: blobs, beforeOpen: func() {
		if _, err := writer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, storage.RuntimeRefPolicy{Version: 2, Mode: "restricted"}); err != nil {
			t.Fatal(err)
		}
	}}
	body, err = peer.RuntimeGraphArtifact(ctx, ref, testAgentBearer, current)
	assertRuntimeFault(t, err, "FORBIDDEN")
	if body != nil {
		t.Fatal("authorization revoked during blob read released bytes")
	}
	metadataOnly := &TenantStore{db: db}
	root, err := metadataOnly.Read(ctx, ref.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.ExportTenantArchive(ctx); !errors.Is(err, ErrGraphArchiveNeedsObjects) {
		t.Fatalf("metadata-only backup accepted a published external graph: %v", err)
	}
}

type graphReadHook struct {
	graphblob.Local
	beforeOpen func()
}

func TestScyllaGraphReactivatesReadyBuildWhenBranchReturnsToItsCommit(t *testing.T) {
	_, store, project, _ := runtimeFixture(t)
	blobs, keys := testGraphStorage(t)
	store.graphBlobs, store.graphKeys = blobs, keys
	ctx := t.Context()
	ref := linkTestRepository(t, store, project)
	a := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	b := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("b", 40)}
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, a.Name, []storage.RepositoryBranch{a}); err != nil {
		t.Fatal(err)
	}
	build, err := store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 1, b.Name, []storage.RepositoryBranch{b}); err != nil {
		t.Fatal(err)
	}
	history, err := store.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, testGraphArtifact(t, build))
	if err != nil || history.Current {
		t.Fatalf("stale ready artifact unexpectedly went live: %+v, %v", history, err)
	}
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 2, a.Name, []storage.RepositoryBranch{a}); err != nil {
		t.Fatal(err)
	}
	reused, err := store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil || reused.State != "ready" || reused.ID != build.ID {
		t.Fatalf("returning branch did not reuse its ready build: %+v, %v", reused, err)
	}
	status, err := store.RuntimeGraphStatus(ctx, ref, testOwnerBearer, "", "")
	if err != nil || status.Snapshot == nil || status.Snapshot.ID != history.Snapshot.ID || status.Stale {
		t.Fatalf("ready build did not become current when its commit returned: %+v, %v", status, err)
	}
}

func (store graphReadHook) Open(ctx context.Context, repository, digest string) (io.ReadCloser, error) {
	store.beforeOpen()
	return store.Local.Open(ctx, repository, digest)
}

func TestScyllaGraphRepairsMissingCiphertextWithTheOriginalSnapshot(t *testing.T) {
	_, store, project, _ := runtimeFixture(t)
	blobs, keys := testGraphStorage(t)
	store.graphBlobs, store.graphKeys = blobs, keys
	ctx := t.Context()
	ref := linkTestRepository(t, store, project)
	branch := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	build, err := store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil {
		t.Fatal(err)
	}
	artifact := testGraphArtifact(t, build)
	initial, err := store.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, artifact)
	if err != nil || !initial.Current {
		t.Fatalf("publish fixture: %v", err)
	}
	root, err := store.Read(ctx, ref.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	row, found, err := readRuntimeGraphSnapshot(ctx, root, ref, initial.Snapshot.ID)
	if err != nil || !found {
		t.Fatalf("read object reference: %v", err)
	}
	if err := blobs.Remove(ctx, graphBlobDirectory(ref), row.Object.Digest); err != nil {
		t.Fatal(err)
	}
	status, err := store.RuntimeGraphStatus(ctx, ref, testOwnerBearer, branch.Name, "")
	if err != nil || status.Snapshot == nil {
		t.Fatalf("read published metadata: %v", err)
	}
	if body, err := store.RuntimeGraphArtifact(ctx, ref, testOwnerBearer, status); err == nil || body != nil {
		t.Fatal("a missing ciphertext yielded graph bytes")
	}
	repaired, err := store.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, artifact)
	if err != nil || !repaired.Current || repaired.Snapshot.ID != initial.Snapshot.ID ||
		!repaired.Snapshot.CreatedAt.Equal(initial.Snapshot.CreatedAt) || repaired.Snapshot.ContentSHA256 != artifact.Digest {
		t.Fatalf("repair changed the immutable graph snapshot: %+v, %v", repaired, err)
	}
	if body, err := store.RuntimeGraphArtifact(ctx, ref, testOwnerBearer, status); err != nil || !bytes.Equal(body, artifact.Body) {
		t.Fatalf("could not read repaired graph object: %v", err)
	}
}

func testGraphStorage(t *testing.T) (graphblob.Local, *storage.ContentKeyring) {
	t.Helper()
	path := testGraphKeyringFile(t)
	keys, err := storage.LoadContentKeys(path)
	if err != nil {
		t.Fatal(err)
	}
	return graphblob.Local{Directory: filepath.Join(t.TempDir(), "objects")}, keys
}

func testGraphKeyringFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "keyring.json")
	if err := os.WriteFile(path, []byte(`{"active":"fixture","keys":{"fixture":"YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE="}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testGraphArtifact(t *testing.T, build storage.GraphBuild) storage.RuntimeGraphArtifact {
	t.Helper()
	artifact := codeindex.Artifact{Commit: build.Commit, Profile: build.Profile,
		Coverage: codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}},
		Nodes:    []codeindex.Node{{ID: "build", Name: "Build", Kind: "function", Path: "build.go", Line: 1}}, Edges: []codeindex.Edge{}}
	body, err := json.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	return storage.RuntimeGraphArtifact{Digest: contentRef(body), Body: body, Coverage: artifact.Coverage}
}
