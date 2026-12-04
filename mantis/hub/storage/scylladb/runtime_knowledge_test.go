// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaKnowledgeEncryptsRevisionsAndPreservesVisibility(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	_, keys := testGraphStorage(t)
	writer, peer := &TenantStore{db: db, contentKeys: keys}, &TenantStore{db: db, contentKeys: keys}
	project, other := setupRuntimeFixture(t, writer)
	input := storage.RuntimeDocumentDraft{DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: project.Project}, Name: "repair-log"},
		MediaType: "text/plain", Content: []byte("Reason for checking the old lease"), RequestID: "save-document"}
	first, err := writer.PutRuntimeDocument(ctx, project, testAgentBearer, input)
	if err != nil || first.Version != 1 {
		t.Fatalf("write project document: %+v, %v", first, err)
	}
	input.RequestID, input.Content = "new-document", []byte("Confirm the current lease before saving")
	second, err := peer.PutRuntimeDocument(ctx, project, testAgentBearer, input)
	if err != nil || second.Version != 2 {
		t.Fatalf("write next document version: %+v, %v", second, err)
	}
	if all, err := writer.ListRuntimePlanDocuments(ctx, project, testOwnerBearer, input.DocumentScope); err != nil ||
		len(all) != 1 || all[0] != second {
		t.Fatalf("document heads are inconsistent: %+v, %v", all, err)
	}
	doc, err := writer.ReadRuntimePlanDocument(ctx, project, testOwnerBearer, first.DocumentRef)
	if err != nil || string(doc.Content) != "Reason for checking the old lease" {
		t.Fatalf("historical document is unavailable: %+v, %v", doc, err)
	}
	input.Project = other.Project
	_, err = writer.PutRuntimeDocument(ctx, other, testAgentBearer, input)
	assertRuntimeFault(t, err, "FORBIDDEN")

	ref := storage.MemoryRef{Project: project.Project, Scope: "agent", Owner: "agent", Key: "repairs/lease"}
	memory := storage.RuntimeMemoryWrite{MemoryRef: ref, Body: "Verify ownership of the lease", RequestID: "save-private-memory"}
	revision, err := writer.PutRuntimeMemory(ctx, project, testAgentBearer, memory)
	if err != nil || revision.Version != 1 {
		t.Fatalf("write private memory: %+v, %v", revision, err)
	}
	another := storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer, Credential: "another-knowledge-agent",
		ID: "another", Name: "Another Agent", Scope: "write"}
	if _, _, err := writer.CreateRuntimeAgent(ctx, another); err != nil {
		t.Fatal(err)
	}
	_, err = peer.ReadRuntimeMemory(ctx, project, another.Credential, ref)
	assertRuntimeFault(t, err, "FORBIDDEN")
	snap, err := writer.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		key, plaintext string
	}{{documentRevisionKey(first.DocumentRef), string(doc.Content)}, {memoryRevisionKey(revision.MemoryRef), memory.Body}} {
		raw, found, err := snap.Get(ctx, check.key)
		if err != nil || !found || bytes.Contains(raw, []byte(check.plaintext)) {
			t.Fatalf("knowledge revision was not persisted as an encrypted envelope: %v", err)
		}
	}
	deletion := storage.RuntimeMemoryDelete{MemoryRef: ref, ExpectedVersion: 1, RequestID: "delete-memory", InputSHA256: strings.Repeat("b", 64)}
	if deleted, err := peer.DeleteRuntimeMemory(ctx, project, testAgentBearer, deletion); err != nil || deleted.ThroughVersion != 1 {
		t.Fatalf("delete memory version: %+v, %v", deleted, err)
	}
	_, err = writer.PutRuntimeMemory(ctx, project, testAgentBearer, memory)
	assertRuntimeFault(t, err, "NOT_FOUND")
	if history, err := peer.ListRuntimeMemoryHistory(ctx, project, testOwnerBearer, ref, ""); err != nil || len(history) != 0 {
		t.Fatalf("deleted memory remained in history: %+v, %v", history, err)
	}
}
