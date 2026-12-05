//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"fmt"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesMaintenanceCommandsAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	file := storage.MemoryFileRef{Project: project.Project, Machine: "maintenance-fixture", LogicalPath: "AGENTS.md"}
	publishFile := func(t *testing.T, version int) {
		t.Helper()
		previous := version - 1
		address := file.Address()
		address.Version = 0
		row, err := peer.PutRuntimeMemory(ctx, project, testOwnerBearer, storage.RuntimeMemoryWrite{
			MemoryRef: address, ExpectedVersion: &previous, Body: fmt.Sprintf("Workspace version %d", version),
			RequestID: fmt.Sprintf("seed-maintenance-file-%d", version),
		})
		if err != nil || row.Version != version {
			t.Fatalf("could not seed file revision %d: %v", version, err)
		}
	}
	for version := 1; version <= 3; version++ {
		publishFile(t, version)
	}
	ageMemoryFileRevisions(t, writer, project, file)

	preview := storage.MemoryFileRetentionInput{Project: project.Project, FileKeepVersions: 1, FileMaxAgeHours: 1, Limit: 10,
		RequestID: "live-maintenance-preview"}
	file.Version = 1
	t.Run("historical pin after the file was unpinned", func(t *testing.T) {
		pinned, unpinned := true, false
		pin := storage.MemoryFilePin{MemoryFileRef: file, RequestID: "pin-before-disconnect", Pinned: &pinned}
		result := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (string, error) {
				got, err := store.PinRuntimeMemoryFileWithReceipt(ctx, project, testOwnerBearer, pin)
				if err != nil {
					return "", err
				}
				if got.MemoryFileRef != file || got.Pinned == nil {
					t.Fatalf("pin receipt lost its exact file version: %+v", got)
				}
				return got.Status(), nil
			}, func() {
				next := pin
				next.Pinned, next.RequestID = &unpinned, "unpin-before-reply"
				if got, err := peer.PinRuntimeMemoryFileWithReceipt(ctx, project, testOwnerBearer, next); err != nil || got.Pinned == nil || *got.Pinned {
					t.Fatalf("could not remove the original pin: %v", err)
				}
			}, storage.MemoryFilePinEvent, storage.MemoryFilePinEvent)
		if result != "pinned" {
			t.Fatalf("expected the original pinned acknowledgment, got %q", result)
		}
		if got, err := peer.RetainRuntimeMemoryFiles(ctx, project, testOwnerBearer, preview); err != nil || got.Applied || got.FileVersions != 2 {
			t.Fatalf("old pin replay restored the removed protection: %+v (%v)", got, err)
		}
		_, err := peer.PinRuntimeMemoryFileWithReceipt(ctx, project, testAgentBearer, pin)
		assertRuntimeFault(t, err, "FORBIDDEN")
	})

	t.Run("applied and empty retention reports", func(t *testing.T) {
		first := preview
		first.Apply, first.Limit, first.RequestID = true, 1, "prune-before-disconnect"
		cursor := liveProjectCursor(t, peer, project)
		faults.failBefore = context.DeadlineExceeded
		_, err := writer.RetainRuntimeMemoryFiles(ctx, project, testOwnerBearer, first)
		assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
		if row, err := peer.ReadRuntimeMemory(ctx, project, testOwnerBearer, file.Address()); err != nil || row.Version != 1 || liveProjectCursor(t, peer, project) != cursor {
			t.Fatalf("prepublication failure deleted a version or changed the project cursor: %v", err)
		}
		got := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.MemoryFileRetentionReport, error) {
				return store.RetainRuntimeMemoryFiles(ctx, project, testOwnerBearer, first)
			}, func() {
				second := first
				second.RequestID = "next-maintenance-batch"
				if more, err := peer.RetainRuntimeMemoryFiles(ctx, project, testOwnerBearer, second); err != nil || more.FileVersions != 1 {
					t.Fatalf("could not complete the next maintenance batch: %+v (%v)", more, err)
				}
			}, "knowledge_retention_applied", "knowledge_retention_applied")
		if !got.Applied || got.FileVersions != 1 {
			t.Fatalf("expected the original one-version batch, got %+v", got)
		}
		changed := first
		changed.Limit = 2
		_, err = peer.RetainRuntimeMemoryFiles(ctx, project, testOwnerBearer, changed)
		assertRuntimeFault(t, err, "CONFLICT")
		empty := first
		empty.RequestID = "empty-maintenance-batch"
		got = verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.MemoryFileRetentionReport, error) {
				return store.RetainRuntimeMemoryFiles(ctx, project, testOwnerBearer, empty)
			}, func() { publishFile(t, 4) }, "memory_saved")
		if !got.Applied || got.FileVersions != 0 {
			t.Fatalf("empty batch replay changed its original count: %+v", got)
		}
		if got, err := peer.RetainRuntimeMemoryFiles(ctx, project, testOwnerBearer, preview); err != nil || got.Applied || got.FileVersions != 1 {
			t.Fatalf("empty batch replay pruned a subsequently eligible version: %+v (%v)", got, err)
		}
	})

	t.Run("search rebuild returns its original count", func(t *testing.T) {
		save := func(name string) {
			in := storage.RuntimeMemoryWrite{MemoryRef: storage.MemoryRef{Project: project.Project, Scope: "project", Key: "fixture/" + name},
				Body: "Searchable project memory " + name, RequestID: "save-search-fixture-" + name}
			if _, err := peer.PutRuntimeMemory(ctx, project, testOwnerBearer, in); err != nil {
				t.Fatal(err)
			}
		}
		save("first")
		cursor := liveProjectCursor(t, peer, project)
		got := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.MemorySearchIndexReport, error) {
				return store.RebuildRuntimeMemorySearchWithReceipt(ctx, project, testOwnerBearer, "rebuild-before-disconnect")
			}, func() {
				save("second")
				if current, err := peer.RebuildRuntimeMemorySearchWithReceipt(ctx, project, testOwnerBearer, "later-rebuild"); err != nil || current.Indexed != 2 {
					t.Fatalf("could not build the newer projection: %+v (%v)", current, err)
				}
			}, storage.MemorySearchRebuiltEvent, "memory_saved", storage.MemorySearchRebuiltEvent)
		if got.Indexed != 1 || got.Generation != cursor {
			t.Fatalf("replayed rebuild did not retain the original count and generation: %+v", got)
		}
	})

	t.Run("repository link returns its original identity", func(t *testing.T) {
		first := storage.RepositoryLinkCommand{Binding: storage.RuntimeRepository{ID: "repository-first", Project: project.Project,
			Remote: "github.com/fixture/first", OpenSpecRoot: "openspec"}, RequestID: "link-before-disconnect"}
		got := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.RuntimeRepository, error) {
				return store.ApplyRuntimeRepositoryLink(ctx, project, testOwnerBearer, first)
			}, func() {
				second := first
				second.Binding.ID, second.Binding.Remote, second.RequestID = "repository-second", "github.com/fixture/second", "next-repository"
				if _, err := peer.ApplyRuntimeRepositoryLink(ctx, project, testOwnerBearer, second); err != nil {
					t.Fatal(err)
				}
			}, "repository_linked", "repository_linked")
		if got != first.Binding {
			t.Fatalf("repository replay changed the bound identity: %+v", got)
		}
		retry := first
		retry.Binding.ID = "unused-new-repository-id"
		if original, err := peer.ApplyRuntimeRepositoryLink(ctx, project, testOwnerBearer, retry); err != nil || original != got {
			t.Fatalf("regenerated repository ID changed the original binding: %+v (%v)", original, err)
		}
		retry.Binding.Remote = "github.com/fixture/different"
		_, err := peer.ApplyRuntimeRepositoryLink(ctx, project, testOwnerBearer, retry)
		assertRuntimeFault(t, err, "CONFLICT")
	})
	t.Log("Four maintenance commands and empty retention reconciled after head advancement; ten expected project events verified")
}
