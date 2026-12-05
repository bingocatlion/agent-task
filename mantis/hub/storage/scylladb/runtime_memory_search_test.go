// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaMemorySearchRebuildRecoversCommittedReport(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys = keys
	peer := &TenantStore{db: db, contentKeys: keys}
	ctx := t.Context()
	in := storage.RuntimeMemoryWrite{MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "project", Key: "fixture/first"},
		Body: "The first memory to index", RequestID: "save-first-memory"}
	if _, err := writer.PutRuntimeMemory(ctx, key, testOwnerBearer, in); err != nil {
		t.Fatal(err)
	}
	before, err := peer.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil {
		t.Fatal(err)
	}
	db.failBeforeCAS = true
	_, err = writer.RebuildRuntimeMemorySearchWithReceipt(ctx, key, testOwnerBearer, "rebuild-before-publish")
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if board, err := peer.SnapshotRuntimeProject(ctx, key, testOwnerBearer); err != nil || board.Cursor != before.Cursor {
		t.Fatalf("prepublication failure changed the project cursor: %v", err)
	}
	db.loseCASReply = true
	got, err := writer.RebuildRuntimeMemorySearchWithReceipt(ctx, key, testOwnerBearer, "rebuild-after-publish")
	if err != nil || got.Project != key.Project || got.Indexed != 1 || got.Generation != before.Cursor {
		t.Fatalf("could not prove the original projection report after reply loss: %+v (%v)", got, err)
	}
	if prior, err := peer.RebuildRuntimeMemorySearchWithReceipt(ctx, key, testOwnerBearer, "rebuild-after-publish"); err != nil || prior != got {
		t.Fatalf("peer replay changed the projection report: %+v (%v)", prior, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, before.Cursor, true)
	if err != nil || page.Next != before.Cursor+1 || len(page.Items) != 1 || page.Items[0].Kind != storage.MemorySearchRebuiltEvent {
		t.Fatalf("rebuild did not publish exactly one project event: %+v (%v)", page, err)
	}
}
