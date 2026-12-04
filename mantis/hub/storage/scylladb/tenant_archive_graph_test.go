// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestScyllaGraphBackupRestoresObjectsBeforePublishingTenantHead(t *testing.T) {
	source := &TenantStore{db: newProtectionTestBackend()}
	project, _ := setupRuntimeFixture(t, source)
	ctx := t.Context()
	source.graphBlobs, source.graphKeys = testGraphStorage(t)
	ref := linkTestRepository(t, source, project)
	main := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	observation := storage.BranchInventoryCommand{RequestID: "archive-branch", DefaultBranch: main.Name, Branches: []storage.RepositoryBranch{main}}
	if _, err := source.PublishRuntimeBranchObservation(ctx, ref, testOwnerBearer, observation); err != nil {
		t.Fatal(err)
	}
	originalPolicy := storage.RefPolicyCommand{RequestID: "archive-original-policy",
		Policy: storage.RuntimeRefPolicy{Mode: "restricted"}}
	if _, err := source.ApplyRuntimeRefPolicy(ctx, ref, testOwnerBearer, originalPolicy); err != nil {
		t.Fatal(err)
	}
	if _, err := source.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, storage.RuntimeRefPolicy{Version: 1, Mode: "project"}); err != nil {
		t.Fatal(err)
	}
	build, err := source.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil {
		t.Fatal(err)
	}
	artifact := testGraphArtifact(t, build)
	artifact.RequestID = "archive-graph-publication"
	published, err := source.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, artifact)
	if err != nil {
		t.Fatal(err)
	}
	fence, err := source.BeginTenantWriteFreeze(ctx, project.Tenant, "archive-graph")
	if err != nil {
		t.Fatal(err)
	}
	archive, err := source.ExportFrozenTenantArchive(ctx, fence)
	if err != nil || len(archive.GraphObjects) != 1 || archive.GraphObjects[0].SnapshotID != published.Snapshot.ID {
		t.Fatalf("frozen backup did not contain the referenced graph envelope: %v", err)
	}
	raw, err := json.Marshal(archive)
	if err != nil || bytes.Contains(raw, artifact.Body) {
		t.Fatalf("serialize encrypted graph backup: %v", err)
	}
	var restored TenantArchive
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	image, err := ProjectRuntimeArchiveWithGraphKeys(ctx, restored, source.graphKeys)
	if err != nil || len(image.Unmapped) != 0 || image.OpenGraphs == nil {
		t.Fatalf("graph archive did not project its complete history: %v, %v", image.Unmapped, err)
	}
	if len(image.RepositoryReceipts) != 3 || image.RepositoryReceipts[0].CommandKey != observation.ReceiptKey(project.Project) ||
		image.RepositoryReceipts[1].CommandKey != originalPolicy.ReceiptKey(project.Project) {
		t.Fatal("frozen archive lost a repository receipt")
	}
	request, err := storage.NewGraphPublicationRequest(build.RepositoryRef, build.ID, artifact.Digest, artifact.RequestID)
	if err != nil || image.RepositoryReceipts[2].CommandKey != request.Key {
		t.Fatalf("frozen archive lost its graph publication receipt: %v", err)
	}
	graphs, err := image.OpenGraphs(ctx)
	if err != nil || !graphs.Next() {
		t.Fatalf("open protected source graph: %v", err)
	}
	graph, err := graphs.Graph(ctx)
	if err != nil || graph.ID != published.Snapshot.ID || !bytes.Equal(graph.Body, artifact.Body) || graphs.Next() {
		t.Fatalf("projected graph did not retain its metadata and content: %v", err)
	}
	if err := graphs.Close(); err != nil {
		t.Fatal(err)
	}
	frozenSnapshot, err := source.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	metadataOnly := archive
	metadataOnly.FormatVersion = tenantArchiveFormat
	metadataDigest, err := metadataOnly.manifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	sealTarget := storage.ScyllaCutoverTarget{Tenant: archive.Tenant, Root: archive.Root, Revision: archive.Revision,
		StorageEpoch: archive.StorageEpoch, CatalogVersion: archive.CatalogVersion, ArchiveSHA256: metadataDigest}
	if err := verifyCutoverArchiveHead(ctx, frozenSnapshot, sealTarget); !errors.Is(err, ErrCutoverArchiveMismatch) {
		t.Fatalf("source accepted metadata-only archive coordinates for a graph root: %v", err)
	}
	target := &TenantStore{db: newMemoryTenantBackend(), graphBlobs: graphblob.Local{Directory: filepath.Join(t.TempDir(), "objects")},
		graphKeys: source.graphKeys}
	damaged := restored
	damaged.GraphObjects = append([]TenantArchiveGraphObject(nil), restored.GraphObjects...)
	damaged.GraphObjects[0].Envelope = bytes.Clone(restored.GraphObjects[0].Envelope)
	damaged.GraphObjects[0].Envelope[len(damaged.GraphObjects[0].Envelope)-1] ^= 1
	if _, err := target.RestoreTenantArchive(ctx, damaged); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("tampered graph envelope reached restore: %v", err)
	}
	missing := restored
	missing.GraphObjects = nil
	if _, err := target.RestoreTenantArchive(ctx, missing); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("graph-free copy of the manifest reached restore: %v", err)
	}
	noObjects := &TenantStore{db: target.db}
	if _, err := noObjects.RestoreTenantArchive(ctx, restored); !errors.Is(err, ErrGraphArchiveNeedsObjects) {
		t.Fatalf("restore without an object store reached the tenant: %v", err)
	}
	wrongKeyPath := filepath.Join(t.TempDir(), "keys.json")
	if err := os.WriteFile(wrongKeyPath, []byte(`{"active":"fixture","keys":{"fixture":"YmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmI="}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	wrongKeys, err := storage.LoadContentKeys(wrongKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	target.graphKeys = wrongKeys
	_, err = target.RestoreTenantArchive(ctx, restored)
	assertRuntimeFault(t, err, "CONFLICT")
	target.graphKeys = source.graphKeys
	empty, err := target.Read(ctx, project.Tenant)
	if err != nil || empty.head.revision != 0 {
		t.Fatalf("tampered graph backup published a tenant root: %v", err)
	}
	ready, err := target.RestoreTenantArchive(ctx, restored)
	if err != nil || ready.head.root != archive.Root || ready.head.epoch != archive.StorageEpoch+1 {
		t.Fatalf("restore did not publish the verified archive: %v", err)
	}
	policy, err := target.ApplyRuntimeRefPolicy(ctx, ref, testOwnerBearer, originalPolicy)
	if err != nil || policy.Version != 1 || policy.Mode != "restricted" {
		t.Fatalf("restored policy receipt did not replay the original response: %+v, %v", policy, err)
	}
	currentPolicy, err := target.ReadRuntimeRefPolicy(ctx, ref, testOwnerBearer)
	if err != nil || currentPolicy.Version != 2 || currentPolicy.Mode != "project" {
		t.Fatalf("receipt replay modified restored access: %+v, %v", currentPolicy, err)
	}
	receiptReplay, err := target.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, artifact)
	if err != nil || receiptReplay.Current != published.Current || receiptReplay.Snapshot.ID != published.Snapshot.ID {
		t.Fatalf("restored graph publication did not replay the original result: %+v %v", receiptReplay, err)
	}
	status, err := target.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", main.Commit)
	if err != nil || status.Snapshot == nil || status.Snapshot.ID != published.Snapshot.ID ||
		!status.Snapshot.CreatedAt.Equal(published.Snapshot.CreatedAt) {
		t.Fatalf("restored graph lost original snapshot metadata: %+v, %v", status, err)
	}
	if body, err := target.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status); err != nil || !bytes.Equal(body, artifact.Body) {
		t.Fatalf("restored graph ciphertext did not yield the original bytes: %v", err)
	}
	if err := target.graphBlobs.Remove(ctx, graphBlobDirectory(ref), contentRef(restored.GraphObjects[0].Envelope)); err != nil {
		t.Fatal(err)
	}
	replay, err := target.RestoreTenantArchive(ctx, restored)
	if err != nil || !sameTenantHeadPosition(replay.head, ready.head) {
		t.Fatalf("restore replay advanced the storage epoch: %v", err)
	}
	if body, err := target.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status); err != nil || !bytes.Equal(body, artifact.Body) {
		t.Fatalf("idempotent restore did not replace the missing ciphertext: %v", err)
	}
}
