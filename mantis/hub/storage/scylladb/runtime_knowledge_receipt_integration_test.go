//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReplaysFrozenKnowledgeWhileMutationQueueIsBusy(t *testing.T) {
	_, writer, peer := liveRuntimeRaceStores(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	doc := storage.RuntimeDocumentDraft{
		DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: project.Project}, Name: "frozen-guide"},
		Content:     []byte("Original guide"), RequestID: "first-guide",
	}
	memory := storage.RuntimeMemoryWrite{
		MemoryRef: storage.MemoryRef{Project: project.Project, Scope: "project", Key: "repair/frozen"},
		Body:      "Original repair", RequestID: "first-repair",
	}
	firstDoc, err := writer.PutRuntimeDocument(ctx, project, testOwnerBearer, doc)
	if err != nil {
		t.Fatal(err)
	}
	firstMemory, err := writer.PutRuntimeMemory(ctx, project, testOwnerBearer, memory)
	if err != nil {
		t.Fatal(err)
	}
	nextDoc := doc
	nextDoc.RequestID, nextDoc.Content = "next-guide", []byte("Updated guide")
	laterDoc, err := peer.PutRuntimeDocument(ctx, project, testOwnerBearer, nextDoc)
	if err != nil {
		t.Fatal(err)
	}
	nextMemory := memory
	nextMemory.RequestID, nextMemory.Body = "next-repair", "Updated repair"
	laterMemory, err := peer.PutRuntimeMemory(ctx, project, testOwnerBearer, nextMemory)
	if err != nil {
		t.Fatal(err)
	}
	freeze, err := peer.BeginTenantWriteFreeze(ctx, project.Tenant, "freeze-knowledge-receipts")
	if err != nil {
		t.Fatal(err)
	}
	before, err := peer.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	cursor := liveProjectCursor(t, peer, project)
	checkQueuedReplay := func() {
		native := peer.db.(nativeTenantProtection)
		leave, err := nativeMutationQueue.enter(ctx, native.protectionGroup()+"\x00"+project.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		defer leave()
		deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		replayedDoc, err := peer.PutRuntimeDocument(deadline, project, testOwnerBearer, doc)
		if err != nil || replayedDoc != firstDoc {
			t.Fatalf("could not replay committed document while tenant admission is occupied: %v", err)
		}
		replayedMemory, err := peer.PutRuntimeMemory(deadline, project, testOwnerBearer, memory)
		if err != nil || replayedMemory != firstMemory {
			t.Fatalf("could not replay committed memory while tenant admission is occupied: %v", err)
		}
		conflict := doc
		conflict.Content = nextDoc.Content
		_, err = peer.PutRuntimeDocument(deadline, project, testOwnerBearer, conflict)
		assertRuntimeFault(t, err, "CONFLICT")
		_, err = peer.PutRuntimeMemory(deadline, project, "invalid-frozen-credential", memory)
		assertRuntimeFault(t, err, "UNAUTHORIZED")
	}
	checkQueuedReplay()
	nextDoc.RequestID = "new-frozen-guide"
	if _, err := peer.PutRuntimeDocument(ctx, project, testOwnerBearer, nextDoc); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("new document write bypassed the source freeze: %v", err)
	}
	nextMemory.RequestID, nextMemory.Body = "new-frozen-repair", "Must not be written"
	if _, err := peer.PutRuntimeMemory(ctx, project, testOwnerBearer, nextMemory); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("new memory write bypassed the source freeze: %v", err)
	}
	currentDoc, err := peer.ReadRuntimePlanDocument(ctx, project, testOwnerBearer, doc.DocumentRef)
	if err != nil || currentDoc.DocumentMeta != laterDoc || string(currentDoc.Content) != string(nextDoc.Content) {
		t.Fatalf("replay changed the newer document: %v", err)
	}
	currentMemory, err := peer.ReadRuntimeMemory(ctx, project, testOwnerBearer, memory.MemoryRef)
	if err != nil || currentMemory != laterMemory {
		t.Fatalf("replay changed the newer memory: %v", err)
	}
	after, err := peer.Read(ctx, project.Tenant)
	if err != nil || !sameTenantHeadPosition(before.head, after.head) || liveProjectCursor(t, peer, project) != cursor {
		t.Fatalf("replay changed the frozen root or event cursor: %v", err)
	}
	active, err := peer.CurrentTenantWriteFreeze(ctx, project.Tenant)
	if err != nil || active == nil || *active != freeze {
		t.Fatalf("replay changed the frozen write fence: %v", err)
	}
}

func TestLiveScyllaTenantKnowledgeReconciliationDoesNotResubmitUnconfirmedWrite(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	cursor := liveProjectCursor(t, peer, project)
	in := storage.RuntimeDocumentDraft{
		DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: project.Project}, Name: "unconfirmed"},
		Content:     []byte("only an explicit retry may publish this document"), RequestID: "did-not-commit",
	}

	faults.failBefore = context.DeadlineExceeded
	got, err := writer.PutRuntimeDocument(ctx, project, testAgentBearer, in)
	if !errors.Is(err, ErrCommitUnknown) || got != (storage.DocumentMeta{}) {
		t.Fatalf("unconfirmed write returned a successful response: %+v (%v)", got, err)
	}
	if liveProjectCursor(t, peer, project) != cursor {
		t.Fatal("receipt lookup submitted a new write")
	}
	docs, err := peer.ListRuntimePlanDocuments(ctx, project, testAgentBearer, in.DocumentScope)
	if err != nil || len(docs) != 0 {
		t.Fatalf("unconfirmed write created a visible document: %+v (%v)", docs, err)
	}
	confirmed, err := peer.PutRuntimeDocument(ctx, project, testAgentBearer, in)
	if err != nil || confirmed.Version != 1 || liveProjectCursor(t, peer, project) != cursor+1 {
		t.Fatalf("explicit retry did not publish once: %+v (%v)", confirmed, err)
	}
}

func TestLiveScyllaTenantKnowledgeReconciliationRetainsVisibilityAndAuthorization(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	project, _ := setupRuntimeFixture(t, writer)

	t.Run("retired memory stays hidden", func(t *testing.T) {
		ctx := t.Context()
		in := storage.RuntimeMemoryWrite{
			MemoryRef: storage.MemoryRef{Project: project.Project, Scope: "agent", Owner: "agent", Key: "repair/retired"},
			Body:      "retired memory body", RequestID: "remember-before-retirement",
		}
		cursor := liveProjectCursor(t, peer, project)
		faults.interruptResult = func() error {
			deletion := storage.RuntimeMemoryDelete{MemoryRef: in.MemoryRef, ExpectedVersion: 1,
				RequestID: "retire-before-confirmation", InputSHA256: strings.Repeat("a", 64)}
			if _, err := peer.DeleteRuntimeMemory(ctx, project, testAgentBearer, deletion); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
		got, err := writer.PutRuntimeMemory(ctx, project, testAgentBearer, in)
		assertRuntimeFault(t, err, "NOT_FOUND")
		if got != (storage.RuntimeMemoryRecord{}) || liveProjectCursor(t, peer, project) != cursor+2 {
			t.Fatalf("reconciliation disclosed a retired body or advanced the cursor: %+v", got)
		}
	})

	t.Run("revoked credential cannot read the receipt", func(t *testing.T) {
		ctx := t.Context()
		in := storage.RuntimeDocumentDraft{
			DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: project.Project}, Name: "revoked"},
			Content:     []byte("committed before revocation"), RequestID: "remember-before-revocation",
		}
		faults.interruptResult = func() error {
			if err := peer.RevokeRuntimeAgent(ctx, project.Tenant, testOwnerBearer, "agent"); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
		got, err := writer.PutRuntimeDocument(ctx, project, testAgentBearer, in)
		assertRuntimeFault(t, err, "UNAUTHORIZED")
		if got != (storage.DocumentMeta{}) {
			t.Fatalf("revoked credential received the receipt: %+v", got)
		}
		row, err := peer.ReadRuntimePlanDocument(ctx, project, testOwnerBearer, in.DocumentRef)
		if err != nil || string(row.Content) != string(in.Content) || row.Version != 1 {
			t.Fatalf("Owner did not observe the committed document: %+v (%v)", row, err)
		}
	})
}

func TestLiveScyllaTenantReconcilesKnowledgeCommandsAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	project, _ := setupRuntimeFixture(t, writer)

	t.Run("document after a newer revision", func(t *testing.T) {
		ctx := t.Context()
		in := storage.RuntimeDocumentDraft{
			DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: project.Project}, Name: "repair"},
			MediaType:   "text/plain", Content: []byte("initial repair evidence"), RequestID: "save-repair",
		}
		got := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.DocumentMeta, error) {
				return store.PutRuntimeDocument(ctx, project, testAgentBearer, in)
			}, func() {
				next := in
				next.Content, next.RequestID = []byte("newer repair evidence"), "next-repair"
				if meta, err := peer.PutRuntimeDocument(ctx, project, testAgentBearer, next); err != nil || meta.Version != 2 {
					t.Fatalf("could not publish the next document: %+v (%v)", meta, err)
				}
			}, "document_saved", "document_saved")
		if got.Version != 1 {
			t.Fatalf("expected original document revision: %+v", got)
		}
		in.Content = []byte("different input")
		_, err := peer.PutRuntimeDocument(ctx, project, testAgentBearer, in)
		assertRuntimeFault(t, err, "CONFLICT")
	})

	t.Run("memory after a newer revision", func(t *testing.T) {
		ctx := t.Context()
		in := storage.RuntimeMemoryWrite{
			MemoryRef: storage.MemoryRef{Project: project.Project, Scope: "agent", Owner: "agent", Key: "repair/history"},
			Body:      "first private revision", RequestID: "remember-repair",
		}
		got := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.RuntimeMemoryRecord, error) {
				return store.PutRuntimeMemory(ctx, project, testAgentBearer, in)
			}, func() {
				next := in
				next.Body, next.RequestID = "next private revision", "next-memory"
				if result, err := peer.PutRuntimeMemory(ctx, project, testAgentBearer, next); err != nil || result.Version != 2 {
					t.Fatalf("could not publish the next memory revision: %+v (%v)", result, err)
				}
			}, "memory_saved", "memory_saved")
		if got.Version != 1 || got.Body != in.Body {
			t.Fatalf("expected original memory version and body: %+v", got)
		}
	})

	t.Run("memory deletion after recreation", func(t *testing.T) {
		ctx := t.Context()
		ref := storage.MemoryRef{Project: project.Project, Scope: "project", Key: "repair/recreated"}
		in := storage.RuntimeMemoryWrite{MemoryRef: ref, Body: "old memory"}
		original, err := peer.PutRuntimeMemory(ctx, project, testAgentBearer, in)
		if err != nil {
			t.Fatal(err)
		}
		deletion := storage.RuntimeMemoryDelete{MemoryRef: ref, ExpectedVersion: original.Version,
			RequestID: "delete-to-recreate", InputSHA256: strings.Repeat("a", 64)}
		got := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.MemoryDeletion, error) {
				return store.DeleteRuntimeMemory(ctx, project, testAgentBearer, deletion)
			}, func() {
				in.Body, in.ExpectedVersion = "new memory", &original.Version
				if row, err := peer.PutRuntimeMemory(ctx, project, testAgentBearer, in); err != nil || row.Version != 2 {
					t.Fatalf("could not recreate the memory: %+v (%v)", row, err)
				}
			}, "memory_deleted", "memory_saved")
		if got.ThroughVersion != original.Version {
			t.Fatalf("expected original deletion boundary: %+v", got)
		}
		current, err := peer.ReadRuntimeMemory(ctx, project, testAgentBearer, ref)
		if err != nil || current.Version != 2 || current.Body != "new memory" {
			t.Fatalf("replaying deletion disturbed the recreated memory: %+v (%v)", current, err)
		}
	})

	t.Run("workspace file synchronization", func(t *testing.T) {
		ctx := t.Context()
		in := storage.RuntimeMemoryFileSync{
			MemoryFileRef: storage.MemoryFileRef{Project: project.Project, Machine: "fixture", LogicalPath: "AGENTS.md"},
			RequestID:     "initial-file", Body: "workspace backup", Fingerprint: strings.Repeat("b", 64),
		}
		got := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.MemoryFileSyncResult, error) {
				return store.SyncRuntimeMemoryFile(ctx, project, testOwnerBearer, in)
			}, func() {
				if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "after-sync")); err != nil {
					t.Fatal(err)
				}
			}, "memory_saved", "task_created")
		if got.State != "applied" || got.Head.Version != 1 {
			t.Fatalf("expected original workspace file receipt: %+v", got)
		}
	})

	t.Run("workspace file conflict approval", func(t *testing.T) {
		ctx := t.Context()
		in := storage.RuntimeMemoryFileSync{
			MemoryFileRef: storage.MemoryFileRef{Project: project.Project, Machine: "fixture-approval", LogicalPath: "AGENTS.md"},
			RequestID:     "file-before-conflict", Body: "current backup", Fingerprint: strings.Repeat("c", 64),
		}
		if _, err := peer.SyncRuntimeMemoryFile(ctx, project, testOwnerBearer, in); err != nil {
			t.Fatal(err)
		}
		in.RequestID, in.Body, in.Fingerprint = "file-conflict", "offline backup", strings.Repeat("d", 64)
		conflict, err := peer.SyncRuntimeMemoryFile(ctx, project, testOwnerBearer, in)
		if err != nil || conflict.State != "conflict" {
			t.Fatalf("could not stage workspace conflict: %+v (%v)", conflict, err)
		}
		approval := storage.RuntimeMemoryFileResolution{ConflictID: conflict.ConflictID, ExpectedVersion: 1, Resolution: "current",
			RequestID: "approval", Fingerprint: strings.Repeat("e", 64)}
		got := verifyKnowledgeReplyAfterHeadAdvance(t, faults, writer, peer, project,
			func(store *TenantStore) (storage.MemoryFileSyncResult, error) {
				return store.ResolveRuntimeMemoryFileConflict(ctx, project, testOwnerBearer, approval)
			}, func() {
				if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "after-approval")); err != nil {
					t.Fatal(err)
				}
			}, "memory_file_conflict_resolved", "task_created")
		if got.State != "resolved" || got.Head.Version != 1 {
			t.Fatalf("expected original conflict approval: %+v", got)
		}
	})
}

// Scylla acknowledges the CQL write before the fault drops its response. A
// second session then commits so observing only the latest head cannot prove
// the outcome. The project cursor checks that receipt lookup publishes nothing.
func verifyKnowledgeReplyAfterHeadAdvance[T comparable](t *testing.T, faults *stagedHeadBackend, writer, peer *TenantStore,
	project storage.ProjectKey, command func(*TenantStore) (T, error), advance func(), wantEvents ...string) T {
	t.Helper()
	cursor := liveProjectCursor(t, peer, project)
	faults.interruptResult = func() error {
		advance()
		return context.DeadlineExceeded
	}
	got, err := command(writer)
	if err != nil {
		t.Fatalf("did not restore the original knowledge command after CQL reply loss: %+v (%v)", got, err)
	}
	replay, err := command(peer)
	if err != nil || replay != got {
		t.Fatalf("peer returned a different receipt: %+v (%v), original %+v", replay, err, got)
	}
	page, err := peer.ReadRuntimeProjectEvents(t.Context(), project, testOwnerBearer, cursor, true)
	if err != nil {
		t.Fatal(err)
	}
	kinds := make([]string, 0, len(page.Items))
	for _, item := range page.Items {
		kinds = append(kinds, item.Kind)
	}
	if !reflect.DeepEqual(kinds, wantEvents) {
		t.Fatalf("replay changed project events: %v, want %v", kinds, wantEvents)
	}
	return got
}
