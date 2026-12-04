// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaMemoryFileRetentionPreservesProtectedVersions(t *testing.T) {
	_, keys := testGraphStorage(t)
	db := newProtectionTestBackend()
	writer := &TenantStore{db: db, contentKeys: keys}
	peer := &TenantStore{db: db, contentKeys: keys}
	verifyMemoryFileRetention(t, writer, peer, func() {})
}

func verifyMemoryFileRetention(t *testing.T, writer, peer *TenantStore, beforePrune func()) {
	t.Helper()
	ctx := t.Context()
	key, other := setupRuntimeFixture(t, writer)
	file := storage.MemoryFileRef{Project: key.Project, Machine: "workstation", LogicalPath: "AGENTS.md"}
	removed := storage.MemoryFileRef{Project: key.Project, Machine: file.Machine, LogicalPath: "CLAUDE.md"}
	pending := storage.MemoryFileRef{Project: key.Project, Machine: file.Machine, LogicalPath: "memory/pending.md"}
	neighbor := file
	neighbor.Project = other.Project
	neighborRef := neighbor.Address()
	writes := []storage.RuntimeMemoryWrite{}
	publish := func(project storage.ProjectKey, file storage.MemoryFileRef, version int) {
		t.Helper()
		expected := version - 1
		in := storage.RuntimeMemoryWrite{MemoryRef: file.Address(), ExpectedVersion: &expected,
			Body: fmt.Sprintf("Original file version %d", version), RequestID: fmt.Sprintf("save-%s-%d", file.LogicalPath[:3], version)}
		out, err := writer.PutRuntimeMemory(ctx, project, testOwnerBearer, in)
		if err != nil || out.Version != version {
			t.Fatalf("published version %d for %s = %+v, %v", version, file.LogicalPath, out, err)
		}
		writes = append(writes, in)
	}
	stage := func(file storage.MemoryFileRef, version int, request string) string {
		t.Helper()
		out, err := peer.SyncRuntimeMemoryFile(ctx, key, testOwnerBearer, storage.RuntimeMemoryFileSync{
			MemoryFileRef: file, ExpectedVersion: version, Body: "Offline draft", RequestID: request, Fingerprint: strings.Repeat("a", 64),
		})
		if err != nil || out.State != "conflict" || out.ConflictID == "" {
			t.Fatalf("staged candidate = %+v, %v", out, err)
		}
		return out.ConflictID
	}
	review := func(id string, version int, request string) {
		t.Helper()
		out, err := writer.ResolveRuntimeMemoryFileConflict(ctx, key, testOwnerBearer, storage.RuntimeMemoryFileResolution{
			ConflictID: id, ExpectedVersion: version, Resolution: "merged", Body: "Merged by Owner",
			RequestID: request, Fingerprint: strings.Repeat("b", 64),
		})
		if err != nil || out.Head.Version != version+1 {
			t.Fatalf("reviewed candidate = %+v, %v", out, err)
		}
	}

	for version := 1; version <= 4; version++ {
		publish(key, file, version)
	}
	prunedReplay := writes[2]
	resolved := stage(file, 2, "protect-resolved")
	review(resolved, 4, "resolve-early")
	for version := 6; version <= 8; version++ {
		publish(key, file, version)
	}
	publish(key, removed, 1)
	publish(key, removed, 2)
	if _, err := writer.DeleteRuntimeMemory(ctx, key, testOwnerBearer, storage.RuntimeMemoryDelete{
		MemoryRef: removed.Address(), ExpectedVersion: 2, RequestID: "remove-file", InputSHA256: strings.Repeat("c", 64),
	}); err != nil {
		t.Fatal(err)
	}
	publish(key, removed, 3)
	publish(key, pending, 1)
	publish(key, pending, 2)
	pendingID := stage(pending, 1, "protect-pending")
	publish(key, pending, 3)
	publish(other, neighbor, 1)
	publish(other, neighbor, 2)

	ageMemoryFileRevisions(t, writer, key, file)
	beforePrune()

	pin := func(file storage.MemoryFileRef, version int, value bool) error {
		file.Version = version
		return peer.PinRuntimeMemoryFile(ctx, key, testOwnerBearer, file, value)
	}
	if err := pin(file, 1, true); err != nil {
		t.Fatal(err)
	}
	plan := storage.MemoryFileRetentionInput{Project: key.Project, FileKeepVersions: 1, FileMaxAgeHours: 1, Limit: 10}
	_, err := peer.RetainRuntimeMemoryFiles(ctx, key, testAgentBearer, plan)
	assertRuntimeFault(t, err, "FORBIDDEN")
	preview, err := writer.RetainRuntimeMemoryFiles(ctx, key, testOwnerBearer, plan)
	if err != nil || preview.Applied || preview.FileVersions != 3 {
		t.Fatalf("retention preview = %+v, %v", preview, err)
	}
	old, err := peer.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := old.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err := pin(file, 7, true); err != nil {
		t.Fatal(err)
	}
	batch := plan
	batch.Apply, batch.Limit = true, 1
	applied, err := writer.RetainRuntimeMemoryFiles(ctx, key, testOwnerBearer, batch)
	if err != nil || !applied.Applied || applied.FileVersions != 1 {
		t.Fatalf("apply one prune = %+v, %v", applied, err)
	}
	oldRef := file.Address()
	oldRef.Version = 3
	oldHead, err := readMemoryHead(ctx, old, oldRef)
	if err != nil {
		t.Fatal(err)
	}
	if row, err := peer.readMemoryRevision(ctx, old, oldRef, oldHead); err != nil || row.Version != 3 {
		t.Fatalf("protected reader lost the pruned version = %+v, %v", row, err)
	}
	_, err = peer.ReadRuntimeMemory(ctx, key, testOwnerBearer, oldRef)
	assertRuntimeFault(t, err, "NOT_FOUND")
	_, err = peer.PutRuntimeMemory(ctx, key, testOwnerBearer, prunedReplay)
	assertRuntimeFault(t, err, "NOT_FOUND")
	assertRuntimeFault(t, pin(file, 3, true), "NOT_FOUND")
	assertRuntimeFault(t, pin(removed, 2, true), "NOT_FOUND")
	if err := pin(file, 7, false); err != nil {
		t.Fatal(err)
	}

	plan.Apply = true
	var results [2]int
	var failures [2]error
	var workers sync.WaitGroup
	for i, store := range []*TenantStore{writer, peer} {
		workers.Go(func() {
			report, err := store.RetainRuntimeMemoryFiles(ctx, key, testOwnerBearer, plan)
			results[i], failures[i] = report.FileVersions, err
		})
	}
	workers.Wait()
	slices.Sort(results[:])
	if failures[0] != nil || failures[1] != nil || results != [2]int{0, 2} {
		t.Fatalf("concurrent prune counts = %v, errors %v", results, failures)
	}
	history, err := peer.ListRuntimeMemoryHistory(ctx, key, testOwnerBearer, file.Address(), "")
	if err != nil {
		t.Fatal(err)
	}
	var versions []int
	for _, row := range history {
		versions = append(versions, row.Version)
	}
	if !slices.Equal(versions, []int{8, 6, 5, 4, 2, 1}) {
		t.Fatalf("retained file history = %v", versions)
	}
	resolution, err := peer.ReadRuntimeMemoryFileConflict(ctx, key, testOwnerBearer, resolved)
	if err != nil || resolution.Base == nil || resolution.Base.Version != 2 || resolution.Observed == nil ||
		resolution.Observed.Version != 4 || resolution.ResolvedVersion != 5 {
		t.Fatalf("resolved conflict references changed = %+v, %v", resolution, err)
	}
	detail, err := peer.ReadRuntimeMemoryFileConflict(ctx, key, testOwnerBearer, pendingID)
	if err != nil || detail.Base == nil || detail.Base.Version != 1 || detail.Observed == nil || detail.Observed.Version != 2 {
		t.Fatalf("pending conflict references changed = %+v, %v", detail, err)
	}
	offline := stage(file, 3, "pruned-offline-edit")
	saved, err := peer.ReadRuntimeMemoryFileConflict(ctx, key, testOwnerBearer, offline)
	if err != nil || saved.BaseVersion != 3 || saved.Base != nil || saved.Observed == nil || saved.Observed.Version != 8 {
		t.Fatalf("offline proposal from pruned revision = %+v, %v", saved, err)
	}
	review(offline, 8, "resolve-after-prune")
	view, err := peer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	tombstone := removed.Address()
	tombstone.Version = 2
	head, err := readMemoryHead(ctx, view, tombstone)
	if err != nil || head.Retired != 2 {
		t.Fatalf("delete watermark after pruning = %+v, %v", head, err)
	}
	if _, err := loadMemoryRevision(ctx, view, tombstone, head); err != nil {
		t.Fatalf("physical tombstone revision was pruned: %v", err)
	}
	neighborRef.Version = 1
	if _, err := peer.ReadRuntimeMemory(ctx, other, testOwnerBearer, neighborRef); err != nil {
		t.Fatalf("neighboring project changed: %v", err)
	}
}

func ageMemoryFileRevisions(t *testing.T, store *TenantStore, key storage.ProjectKey, recent storage.MemoryFileRef) {
	t.Helper()
	ctx := t.Context()
	view, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	cutoff := view.head.committedAt.Add(-2 * time.Hour)
	var changes []Mutation
	prefix := "memory-revision/" + key.Project + "/file///"
	err = walkReachableNodes(ctx, view.head.root, view.readNodeBody, func(_ string, node treeNode, _ []byte) error {
		if !strings.HasPrefix(node.Key, prefix) {
			return nil
		}
		row, err := decodeArchiveValue[runtimeMemoryRevision](node.Value)
		if err != nil {
			return err
		}
		if row.Ref.Key == recent.Address().Key && row.Ref.Version == 6 {
			return nil
		}
		row.Created = cutoff
		body, err := json.Marshal(row)
		if err == nil {
			changes = append(changes, Mutation{Key: node.Key, Value: body})
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) == 0 {
		t.Fatal("fixture did not age any file revisions")
	}
	if _, err := view.Apply(ctx, changes); err != nil {
		t.Fatal(err)
	}
}
