// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestScyllaKnowledgeRetentionResumesAfterRemovingReservedObject(t *testing.T) {
	db := newProtectionTestBackend()
	writer, peer := &TenantStore{db: db}, &TenantStore{db: db}
	key, ref, file, blobs, protected, orphans := setupKnowledgeRetentionFixture(t, writer, peer)
	in := knowledgeRetentionFixturePolicy(key)
	ctx := t.Context()
	preview, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)
	if err != nil || preview != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}) {
		t.Fatalf("preview = %+v, %v", preview, err)
	}
	interrupted := errors.New("fixture disconnected after removing reserved object")
	writer.graphBlobs = &knowledgeRemovalFailure{JournalStore: blobs, failure: interrupted}
	in.Apply = true
	if _, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in); !errors.Is(err, interrupted) {
		t.Fatalf("expected interruption after removing an orphan, got %v", err)
	}
	view, err := peer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	work, found, err := record[knowledgeRetentionWork](ctx, view, knowledgeRetentionKey(key.Project))
	if err != nil || !found || !work.valid() || len(work.Objects) != 1 || work.FileVersions != 1 {
		t.Fatalf("pending batch = %+v, %v, %v", work, found, err)
	}
	removed := filepath.Join(blobs.Directory, work.Objects[0].Repository, work.Objects[0].Name)
	if _, err := os.Stat(removed); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reserved orphan is still present, stat %v", err)
	}
	for _, path := range orphans {
		if path != removed {
			if _, err := os.Stat(path); err != nil {
				t.Fatal(err)
			}
		}
	}

	other := in
	other.RequestID = "different-batch"
	_, err = peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, other)
	assertRuntimeFault(t, err, "CONFLICT")
	_, err = peer.RetainRuntimeKnowledge(ctx, key, testAgentBearer, in)
	assertRuntimeFault(t, err, "FORBIDDEN")
	assertKnowledgeRetention(t, peer, key, ref, file, protected, orphans, in, removed)
}

func TestScyllaKnowledgeRetentionPreservesReplacedCandidate(t *testing.T) {
	db := newProtectionTestBackend()
	writer, peer := &TenantStore{db: db}, &TenantStore{db: db}
	key, _, _, blobs, _, _ := setupKnowledgeRetentionFixture(t, writer, peer)
	ctx := t.Context()
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply = true
	start := reserveKnowledgeRetentionFixture(t, writer, key, in)
	target := filepath.Join(blobs.Directory, start.Objects[0].Repository, start.Objects[0].Name)
	if err := os.WriteFile(target, []byte("replacement staged content"), 0o600); err != nil {
		t.Fatal(err)
	}
	if result, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in); err != nil || result.FileVersions != 1 || result.GraphObjects != 0 {
		t.Fatalf("replacement replay = %+v, %v", result, err)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "replacement staged content" {
		t.Fatalf("replacement was changed: %q, %v", data, err)
	}
}

func TestScyllaKnowledgeRetentionPreservesReplacementWithMatchingMetadata(t *testing.T) {
	db := newProtectionTestBackend()
	verifyKnowledgeRetentionPreservesReplacementWithMatchingMetadata(t, &TenantStore{db: db}, &TenantStore{db: db})
}

func verifyKnowledgeRetentionPreservesReplacementWithMatchingMetadata(t *testing.T, writer, peer *TenantStore) {
	t.Helper()
	// given
	key, _, _, blobs, protected, orphans := setupKnowledgeRetentionFixture(t, writer, peer)
	ctx := t.Context()
	now := time.Now()
	if err := os.Chtimes(orphans[0], now, now); err != nil {
		t.Fatal(err)
	}
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply = true
	work := reserveKnowledgeRetentionFixture(t, writer, key, in)
	pending := work.Objects[0]
	target := filepath.Join(blobs.Directory, pending.Repository, pending.Name)
	if target != orphans[1] || pending.Digest != "" || pending.Identity == "" || len(work.Graphs) != 0 {
		t.Fatalf("expected only the abandoned stage to be reserved: %+v", pending)
	}
	original, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	replacement := strings.Repeat("x", int(original.Size()))
	staging := target + ".replacement"
	if err := os.WriteFile(staging, []byte(replacement), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(staging, original.ModTime(), original.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(staging, target); err != nil {
		t.Fatal(err)
	}
	observed, err := os.Stat(target)
	if err != nil || os.SameFile(original, observed) || original.Size() != observed.Size() || !original.ModTime().Equal(observed.ModTime()) {
		t.Fatalf("expected a replacement with the original size and mtime: %v", err)
	}

	// when
	result, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)

	// then
	if err != nil || result != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 0}) {
		t.Fatalf("matching-metadata replacement counted as deleted: %+v (%v)", result, err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != replacement {
		t.Fatalf("replacement stage was not preserved: %v", err)
	}
	for _, path := range []string{orphans[0], protected} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("retention removed a graph outside the original batch: %v", err)
		}
	}
	if replay, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in); err != nil || replay != result {
		t.Fatalf("different session did not replay the original count: %+v (%v)", replay, err)
	}
}

func TestScyllaKnowledgeRetentionSafelyResumesLegacyJournal(t *testing.T) {
	db := newProtectionTestBackend()
	verifyKnowledgeRetentionSafelyResumesLegacyJournal(t, &TenantStore{db: db}, &TenantStore{db: db})
}

func verifyKnowledgeRetentionSafelyResumesLegacyJournal(t *testing.T, writer, peer *TenantStore) {
	t.Helper()
	// given
	key, _, _, blobs, protected, _ := setupKnowledgeRetentionFixture(t, writer, peer)
	ctx := t.Context()
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply, in.Limit, in.FileKeepVersions = true, 2, 2
	work := reserveKnowledgeRetentionFixture(t, writer, key, in)
	if len(work.Objects) != 2 {
		t.Fatalf("expected two reserved graph candidates, got %d", len(work.Objects))
	}
	absolute := func(target graphblob.RetentionTarget) string {
		return filepath.Join(blobs.Directory, target.Repository, target.Name)
	}
	absent, present := absolute(work.Objects[0]), absolute(work.Objects[1])
	body, err := os.ReadFile(present)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(absent); err != nil {
		t.Fatal(err)
	}
	for _, candidate := range work.Objects {
		work.Graphs = append(work.Graphs, legacyReservedGraphObject{Directory: candidate.Repository, Name: candidate.Name,
			Digest: candidate.Digest, Size: candidate.Size, Modified: candidate.Modified})
	}
	work.Objects = nil
	if _, err := runRuntimeMutation(ctx, writer, key.Tenant, func(tx *runtimeMutation) (struct{}, error) {
		return struct{}{}, tx.put(knowledgeRetentionKey(key.Project), work)
	}); err != nil {
		t.Fatal(err)
	}

	// when
	result, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)

	// then
	if err != nil || result != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}) {
		t.Fatalf("legacy batch did not account for only the absent object: %+v (%v)", result, err)
	}
	if kept, err := os.ReadFile(present); err != nil || string(kept) != string(body) {
		t.Fatalf("legacy batch removed or changed an object whose identity was unknown: %v", err)
	}
	if _, err := os.Stat(protected); err != nil {
		t.Fatalf("legacy batch affected a referenced graph: %v", err)
	}
	if replay, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in); err != nil || replay != result {
		t.Fatalf("legacy batch result was not replayable: %+v (%v)", replay, err)
	}
}

func TestScyllaKnowledgeRetentionReplaysWithGraphStorageOffline(t *testing.T) {
	db := newProtectionTestBackend()
	verifyKnowledgeRetentionReplayWithGraphStorageOffline(t, &TenantStore{db: db}, &TenantStore{db: db})
}

func verifyKnowledgeRetentionReplayWithGraphStorageOffline(t *testing.T, writer, peer *TenantStore) {
	t.Helper()
	// given
	key, _, _, blobs, _, _ := setupKnowledgeRetentionFixture(t, writer, peer)
	ctx := t.Context()
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply = true
	want, err := writer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)
	if err != nil || want != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}) {
		t.Fatalf("could not settle the original knowledge cleanup: %+v (%v)", want, err)
	}
	before, err := peer.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(blobs.Directory, blobs.Directory+"-offline"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blobs.Directory, []byte("unavailable graph directory"), 0600); err != nil {
		t.Fatal(err)
	}

	// when
	got, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)

	// then
	if err != nil || got != want {
		t.Fatalf("settled ScyllaDB receipt depended on the offline graph volume: %+v (%v)", got, err)
	}
	changed := in
	changed.Limit++
	_, err = peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	_, err = peer.RetainRuntimeKnowledge(ctx, key, testAgentBearer, in)
	assertRuntimeFault(t, err, "FORBIDDEN")
	changed.RequestID = "needs-the-graph-volume"
	if _, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, changed); err == nil {
		t.Fatal("a new cleanup ran with the graph volume offline")
	}
	after, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, before.Cursor, true)
	if err != nil || after.Next != before.Cursor || len(after.Items) != 0 {
		t.Fatalf("replay or a rejected request changed the event stream: %+v (%v)", after, err)
	}
}

func TestScyllaKnowledgeRetentionBootDoesNotReleaseLiveGraphFence(t *testing.T) {
	db := newProtectionTestBackend()
	writer, peer := &TenantStore{db: db}, &TenantStore{db: db}
	key, _, _, _, _, _ := setupKnowledgeRetentionFixture(t, writer, peer)
	in := knowledgeRetentionFixturePolicy(key)
	in.Apply = true
	work := reserveKnowledgeRetentionFixture(t, writer, key, in)
	ctx := t.Context()
	guard, err := writer.lockGraphProject(ctx, key, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = guard.Close() })
	fence, err := writer.beginProjectGraphMaintenance(ctx, key, testOwnerBearer,
		GraphPruneInput{Operation: work.Operation, Before: work.Before, Limit: work.Limit, Apply: true}, true)
	if err != nil {
		t.Fatal(err)
	}
	assertRuntimeFault(t, peer.BootstrapRuntimeOwner(ctx, key.Tenant, testOwnerBearer), "CONFLICT")
	_, err = peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)
	assertRuntimeFault(t, err, "CONFLICT")
	state, err := writer.tenantProtection(ctx, key.Tenant)
	if err != nil || !sameTenantCollection(fence, state.Collection) {
		t.Fatalf("live graph fence was altered: %+v, %v", state.Collection, err)
	}
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = peer.AuthenticateRuntime(ctx, key.Tenant, testAgentBearer)
	assertRuntimeFault(t, err, "FORBIDDEN")
	if actor, err := peer.AuthenticateRuntime(ctx, key.Tenant, testOwnerBearer); err != nil || !actor.Owner {
		t.Fatalf("owner authentication after lock loss = %+v, %v", actor, err)
	}
	if result, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in); err != nil || result.GraphObjects != 1 {
		t.Fatalf("resume after reauthentication = %+v, %v", result, err)
	}
}

func setupKnowledgeRetentionFixture(t *testing.T, writer, peer *TenantStore,
) (storage.ProjectKey, storage.RuntimeRepositoryRef, storage.MemoryFileRef, graphblob.Local, string, []string) {
	t.Helper()
	ctx := t.Context()
	key, _ := setupRuntimeFixture(t, writer)
	blobs, keys := testGraphStorage(t)
	writer.graphBlobs, writer.graphKeys, writer.contentKeys = blobs, keys, keys
	peer.graphBlobs, peer.graphKeys, peer.contentKeys = blobs, keys, keys
	file := storage.MemoryFileRef{Project: key.Project, Machine: "workstation", LogicalPath: "AGENTS.md"}
	for version := 1; version <= 3; version++ {
		expected := version - 1
		if row, err := writer.PutRuntimeMemory(ctx, key, testOwnerBearer, storage.RuntimeMemoryWrite{
			MemoryRef: file.Address(), Body: fmt.Sprintf("retained knowledge version %d", version), ExpectedVersion: &expected,
		}); err != nil || row.Version != version {
			t.Fatalf("write file version = %+v, %v", row, err)
		}
	}
	ageMemoryFileRevisions(t, writer, key, file)

	ref := linkTestRepository(t, writer, key)
	branch := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	build, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil {
		t.Fatal(err)
	}
	artifact := testGraphArtifact(t, build)
	published, err := writer.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, artifact)
	if err != nil || !published.Current {
		t.Fatalf("publish referenced graph = %+v, %v", published, err)
	}
	view, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	graph, found, err := readRuntimeGraphSnapshot(ctx, view, ref, published.Snapshot.ID)
	if err != nil || !found {
		t.Fatalf("inspect protected graph = %v, %v", found, err)
	}
	objectDir := filepath.Join(blobs.Directory, graphBlobDirectory(ref))
	protected := filepath.Join(objectDir, graph.Object.Digest+".json")
	orphan, err := writer.stageGraphObject(ctx, ref, published.Snapshot.ID, artifact)
	if err != nil {
		t.Fatal(err)
	}
	temporary := filepath.Join(objectDir, ".stage-retentionfixture")
	if err := os.WriteFile(temporary, []byte("interrupted stage"), 0o600); err != nil {
		t.Fatal(err)
	}
	orphans := []string{filepath.Join(objectDir, orphan.Digest+".json"), temporary}
	age := time.Now().Add(-48 * time.Hour)
	for _, path := range append(append([]string{}, orphans...), protected) {
		if err := os.Chtimes(path, age, age); err != nil {
			t.Fatal(err)
		}
	}
	return key, ref, file, blobs, protected, orphans
}

func knowledgeRetentionFixturePolicy(key storage.ProjectKey) storage.RuntimeKnowledgeRetention {
	return storage.RuntimeKnowledgeRetention{
		MemoryFileRetentionInput: storage.MemoryFileRetentionInput{Project: key.Project, FileKeepVersions: 1, FileMaxAgeHours: 1, Limit: 1},
		BlobMinAgeHours:          1, RequestID: "retire-knowledge-v1",
	}
}

func reserveKnowledgeRetentionFixture(t *testing.T, writer *TenantStore, key storage.ProjectKey,
	in storage.RuntimeKnowledgeRetention,
) knowledgeRetentionWork {
	t.Helper()
	policy := in
	policy.RequestID = ""
	raw, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	start, err := writer.startKnowledgeRetention(t.Context(), key, testOwnerBearer, in, contentRef(raw))
	if err != nil || !start.work.valid() || start.work.FileVersions != 1 {
		t.Fatalf("reserve retention fixture = %+v, %v", start, err)
	}
	return start.work
}

func assertKnowledgeRetention(t *testing.T, peer *TenantStore, key storage.ProjectKey, ref storage.RuntimeRepositoryRef,
	file storage.MemoryFileRef, protected string, orphans []string, in storage.RuntimeKnowledgeRetention, removed string,
) {
	t.Helper()
	ctx := t.Context()
	result, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in)
	if err != nil || result != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}) {
		t.Fatalf("resume = %+v, %v", result, err)
	}
	if duplicate, err := peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, in); err != nil || duplicate != result {
		t.Fatalf("receipt replay = %+v, %v", duplicate, err)
	}
	diff := in
	diff.BlobMinAgeHours++
	_, err = peer.RetainRuntimeKnowledge(ctx, key, testOwnerBearer, diff)
	assertRuntimeFault(t, err, "CONFLICT")
	_, err = peer.RetainRuntimeKnowledge(ctx, key, testAgentBearer, in)
	assertRuntimeFault(t, err, "FORBIDDEN")
	file.Version = 1
	_, err = peer.ReadRuntimeMemory(ctx, key, testOwnerBearer, file.Address())
	assertRuntimeFault(t, err, "NOT_FOUND")
	for _, version := range []int{2, 3} {
		file.Version = version
		if got, err := peer.ReadRuntimeMemory(ctx, key, testOwnerBearer, file.Address()); err != nil || got.Version != version {
			t.Fatalf("read version %d = %+v, %v", version, got, err)
		}
	}
	for _, path := range append(append([]string{}, orphans...), protected) {
		_, err := os.Stat(path)
		if (path == removed && !errors.Is(err, os.ErrNotExist)) || (path != removed && err != nil) {
			t.Fatalf("wrong graph retention for %s: %v", filepath.Base(path), err)
		}
	}
	status, err := peer.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", strings.Repeat("a", 40))
	if err != nil || status.Snapshot == nil {
		t.Fatalf("protected graph status = %+v, %v", status, err)
	}
	if _, err := peer.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status); err != nil {
		t.Fatal(err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	var prepared, applied int
	for _, event := range page.Items {
		switch event.Kind {
		case "knowledge_retention_prepared":
			prepared++
		case "knowledge_retention_applied":
			applied++
		}
	}
	if prepared != 1 || applied != 1 {
		t.Fatalf("retention events prepared=%d applied=%d", prepared, applied)
	}
}

type knowledgeRemovalFailure struct {
	graphblob.JournalStore
	failure error
}

func (store *knowledgeRemovalFailure) RemoveCandidate(ctx context.Context, dir string, candidate graphblob.Candidate) (bool, error) {
	removed, err := store.JournalStore.RemoveCandidate(ctx, dir, candidate)
	if err == nil && removed {
		return removed, store.failure
	}
	return removed, err
}
