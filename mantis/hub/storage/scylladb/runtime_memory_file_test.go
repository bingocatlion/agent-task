// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaMemoryFileConflictSealsCandidateAndPublishesOneDecision(t *testing.T) {
	ctx := t.Context()
	_, keys := testGraphStorage(t)
	db := newProtectionTestBackend()
	writer := &TenantStore{db: db, contentKeys: keys}
	peer := &TenantStore{db: db, contentKeys: keys}
	key, _ := setupRuntimeFixture(t, writer)
	file := storage.MemoryFileRef{Project: key.Project, Machine: "workstation", LogicalPath: "AGENTS.md"}
	in := storage.RuntimeMemoryFileSync{MemoryFileRef: file, RequestID: "publish-1",
		Fingerprint: strings.Repeat("1", 64), Body: "deployed backup instructions"}
	published, err := writer.SyncRuntimeMemoryFile(ctx, key, testOwnerBearer, in)
	if err != nil || published.State != "applied" || published.Head.Version != 1 {
		t.Fatalf("initial sync = %+v, %v", published, err)
	}
	in.RequestID, in.Fingerprint, in.Body = "offline-draft", strings.Repeat("2", 64), "unique private draft instructions"
	conflict, err := peer.SyncRuntimeMemoryFile(ctx, key, testOwnerBearer, in)
	if err != nil || conflict.State != "conflict" || conflict.ConflictID == "" {
		t.Fatalf("stage candidate = %+v, %v", conflict, err)
	}
	_, err = peer.ReadRuntimeMemoryFileConflict(ctx, key, testAgentBearer, conflict.ConflictID)
	assertRuntimeFault(t, err, "FORBIDDEN")

	view, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	project, err := projectRecord(ctx, view, key.Project)
	if err != nil {
		t.Fatal(err)
	}
	coordinate := memoryFileConflictKey(key.Project, conflict.ConflictID)
	command := storage.CommandKey{Project: key.Project, Principal: "owner", Kind: "memory-file-sync", RequestID: in.RequestID}
	for _, rawKey := range []string{coordinate, claimReceiptKey(command)} {
		raw, found, err := view.Get(ctx, rawKey)
		if err != nil || !found || bytes.Contains(raw, []byte(in.Body)) {
			t.Fatalf("candidate or receipt was missing or exposed its body for %s, error %v", rawKey, err)
		}
	}
	row, found, err := loadMemoryFileConflict(ctx, view, key, conflict.ConflictID)
	if err != nil || !found {
		t.Fatalf("load encrypted candidate = %v, %v", found, err)
	}
	if _, err := keys.Open(key.Tenant, key.Project, []byte(coordinate+"-other"), row.Envelope); err == nil {
		t.Fatal("candidate ciphertext was accepted at a different coordinate")
	}

	decision := storage.RuntimeMemoryFileResolution{ConflictID: conflict.ConflictID, ExpectedVersion: 1,
		Resolution: "incoming", RequestID: "approve-draft", Fingerprint: strings.Repeat("3", 64)}
	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()
	db.beforeCAS = cancel
	db.loseCASReply = true
	result, err := writer.ResolveRuntimeMemoryFileConflict(cancelled, key, testOwnerBearer, decision)
	db.beforeCAS = nil
	if !errors.Is(err, ErrCommitUnknown) || result.State != "" {
		t.Fatalf("lost decision reply = %+v, %v", result, err)
	}
	resolved, err := peer.ResolveRuntimeMemoryFileConflict(ctx, key, testOwnerBearer, decision)
	if err != nil || resolved.State != "resolved" || resolved.Head.Version != 2 {
		t.Fatalf("resolve = %+v, %v", resolved, err)
	}
	replay, err := peer.ResolveRuntimeMemoryFileConflict(ctx, key, testOwnerBearer, decision)
	if err != nil || replay != resolved {
		t.Fatalf("replayed decision = %+v, %v", replay, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, project.Cursor, true)
	if err != nil || len(page.Items) != 2 || page.Items[0].Kind != "memory_saved" ||
		page.Items[1].Kind != "memory_file_conflict_resolved" || page.Items[1].Status != conflict.ConflictID {
		t.Fatalf("project events after resolution = %+v, %v", page, err)
	}
	saved, err := peer.ReadRuntimeMemory(ctx, key, testOwnerBearer, file.Address())
	if err != nil || saved.Version != 2 || saved.Body != in.Body {
		t.Fatalf("resolved backup = %+v, %v", saved, err)
	}
}
