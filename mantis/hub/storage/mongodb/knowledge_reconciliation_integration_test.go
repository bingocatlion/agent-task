// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"context"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func verifyMongoKnowledgeReadback(t *testing.T, writer, peer *Store) {
	previousWriter, previousPeer := writer.contentKeys, peer.contentKeys
	writer.contentKeys = graphFixtureKeyring(t)
	peer.contentKeys = writer.contentKeys
	t.Cleanup(func() { writer.contentKeys, peer.contentKeys = previousWriter, previousPeer })

	t.Run("memory write restores the original revision", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-memory-recovery")
		in := mongoRecoveryMemory(key, "notes")
		before := mongoPlanControlCursor(t, peer, key)
		got := recoverMongoWorkerResult(t, writer, peer, "memory write", func(s *Store) (storage.RuntimeMemoryRecord, error) {
			return s.PutRuntimeMemory(ctx, key, reconciliationOwner, in)
		}, func(prior storage.RuntimeMemoryRecord) {
			next := in
			next.Body, next.RequestID, next.ExpectedVersion = "New memory revision.", "memory-next", &prior.Version
			mongoWriteRecoveryMemory(t, peer, key, next)
		})
		func() {
			defer lockMongoProjectMutation(t, writer, key)()
			limited, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			prior, err := peer.PutRuntimeMemory(limited, key, reconciliationOwner, in)
			if err != nil || !reflect.DeepEqual(prior, got) {
				t.Fatalf("project lock prevented replay of the original memory revision: %v", err)
			}
			changed := in
			changed.Body = "Different memory input."
			_, err = peer.PutRuntimeMemory(limited, key, reconciliationOwner, changed)
			assertClaimFault(t, err, "CONFLICT")
		}()
		now, err := peer.ReadRuntimeMemory(ctx, key, reconciliationOwner, in.MemoryRef)
		if err != nil || got.Version != 1 || got.Body != in.Body || now.Version != 2 || now.Body != "New memory revision." {
			t.Fatalf("recovering the original write changed the newer memory: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("memory recovery respects a subsequent tombstone", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-memory-retired")
		in := mongoRecoveryMemory(key, "retired")
		before := mongoPlanControlCursor(t, peer, key)
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			deletion := mongoRecoveryMemoryDeletion(in.MemoryRef, 1)
			if _, err := peer.DeleteRuntimeMemory(ctx, key, reconciliationOwner, deletion); err != nil {
				t.Fatal(err)
			}
		})
		defer stop()
		got, err := monitored.PutRuntimeMemory(ctx, key, reconciliationOwner, in)
		assertClaimFault(t, err, "NOT_FOUND")
		func() {
			defer lockMongoProjectMutation(t, writer, key)()
			limited, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			retired, err := peer.PutRuntimeMemory(limited, key, reconciliationOwner, in)
			assertClaimFault(t, err, "NOT_FOUND")
			if retired.Version != 0 || retired.Body != "" {
				t.Fatal("contended replay disclosed a retired memory body")
			}
		}()
		if got.Version != 0 || got.Body != "" {
			t.Fatal("recovery disclosed a retired memory body")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("deletion recovery preserves a recreated memory", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-memory-delete")
		in := mongoRecoveryMemory(key, "recreated")
		original := mongoWriteRecoveryMemory(t, writer, key, in)
		before := mongoPlanControlCursor(t, peer, key)
		deletion := mongoRecoveryMemoryDeletion(in.MemoryRef, original.Version)
		got := recoverMongoWorkerResult(t, writer, peer, "memory deletion", func(s *Store) (storage.MemoryDeletion, error) {
			return s.DeleteRuntimeMemory(ctx, key, reconciliationOwner, deletion)
		}, func(_ storage.MemoryDeletion) {
			next := in
			next.Body, next.RequestID, next.ExpectedVersion = "Recreated memory.", "memory-recreated", &original.Version
			mongoWriteRecoveryMemory(t, peer, key, next)
		})
		func() {
			defer lockMongoProjectMutation(t, writer, key)()
			limited, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			prior, err := peer.DeleteRuntimeMemory(limited, key, reconciliationOwner, deletion)
			if err != nil || !reflect.DeepEqual(prior, got) {
				t.Fatalf("project lock prevented replay of the original memory deletion: %v", err)
			}
			changed := deletion
			changed.ExpectedVersion++
			changed.InputSHA256 = digestCredential("delete-through-the-second-version")
			_, err = peer.DeleteRuntimeMemory(limited, key, reconciliationOwner, changed)
			assertClaimFault(t, err, "CONFLICT")
		}()
		now, err := peer.ReadRuntimeMemory(ctx, key, reconciliationOwner, in.MemoryRef)
		if err != nil || got.ThroughVersion != 1 || now.Version != 2 || now.Body != "Recreated memory." {
			t.Fatalf("recovery changed the recreated record: %v", err)
		}
		old := in.MemoryRef
		old.Version = 1
		_, err = peer.ReadRuntimeMemory(ctx, key, reconciliationOwner, old)
		assertClaimFault(t, err, "NOT_FOUND")
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("document write restores the original metadata", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-document-recovery")
		in := mongoRecoveryDocument(key)
		before := mongoPlanControlCursor(t, peer, key)
		got := recoverMongoWorkerResult(t, writer, peer, "document write", func(s *Store) (storage.DocumentMeta, error) {
			return s.PutRuntimeDocument(ctx, key, reconciliationOwner, in)
		}, func(_ storage.DocumentMeta) {
			next := in
			next.Content, next.RequestID = []byte("New project handbook."), "doc-next"
			if _, err := peer.PutRuntimeDocument(ctx, key, reconciliationOwner, next); err != nil {
				t.Fatal(err)
			}
		})
		func() {
			defer lockMongoProjectMutation(t, writer, key)()
			replayCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			prior, err := peer.PutRuntimeDocument(replayCtx, key, reconciliationOwner, in)
			if err != nil || !reflect.DeepEqual(prior, got) {
				t.Fatalf("project lock prevented replay of the original document metadata: %v", err)
			}
			changed := in
			changed.Content = []byte("Different document input.")
			_, err = peer.PutRuntimeDocument(replayCtx, key, reconciliationOwner, changed)
			assertClaimFault(t, err, "CONFLICT")
		}()
		now, err := peer.ReadRuntimePlanDocument(ctx, key, reconciliationOwner, in.DocumentRef)
		if err != nil || got.Version != 1 || now.Version != 2 || string(now.Content) != "New project handbook." {
			t.Fatalf("document recovery changed the newer revision: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("document readback denies a revoked Agent", func(t *testing.T) {
		ctx := t.Context()
		key, _, worker := mongoWorkerWriteFixture(t, writer, "doc-revoked")
		in := mongoRecoveryDocument(key)
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			if err := peer.RevokeRuntimeAgent(ctx, key.Tenant, reconciliationOwner, "worker-doc-revoked"); err != nil {
				t.Fatal(err)
			}
		})
		defer stop()
		got, err := monitored.PutRuntimeDocument(ctx, key, worker, in)
		assertClaimFault(t, err, "UNAUTHORIZED")
		current, err := peer.ReadRuntimePlanDocument(ctx, key, reconciliationOwner, in.DocumentRef)
		if err != nil || got.Version != 0 || current.Version != 1 || string(current.Content) != string(in.Content) {
			t.Fatalf("current authority did not protect the original document: %v", err)
		}
	})
	t.Run("search rebuild keeps its original count after a new rebuild", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-index-recovery")
		mongoWriteRecoveryMemory(t, writer, key, mongoRecoveryMemory(key, "indexed"))
		before := mongoPlanControlCursor(t, peer, key)
		got := recoverMongoWorkerResult(t, writer, peer, "memory search rebuild", func(s *Store) (storage.MemorySearchIndexReport, error) {
			return s.RebuildRuntimeMemorySearchWithReceipt(ctx, key, reconciliationOwner, "index-first")
		}, func(_ storage.MemorySearchIndexReport) {
			mongoWriteRecoveryMemory(t, peer, key, mongoRecoveryMemory(key, "indexed-later"))
			next, err := peer.RebuildRuntimeMemorySearchWithReceipt(ctx, key, reconciliationOwner, "index-next")
			if err != nil || next.Indexed != 2 {
				t.Fatalf("the later index build did not include both records: %v", err)
			}
		})
		func() {
			defer lockMongoProjectMutation(t, writer, key)()
			limited, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			prior, err := peer.RebuildRuntimeMemorySearchWithReceipt(limited, key, reconciliationOwner, "index-first")
			if err != nil || prior != got {
				t.Fatalf("project lock prevented replay of the original search index receipt: %v", err)
			}
		}()
		if got.Indexed != 1 || got.Generation != before {
			t.Fatal("recovery did not return the original index generation and count")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 3)
	})
	t.Run("an uncommitted document requires an explicit retry", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-document-rejected")
		in := mongoRecoveryDocument(key)
		before := mongoPlanControlCursor(t, peer, key)
		stop := rejectPlanControlCommit(t, writer)
		got, err := writer.PutRuntimeDocument(ctx, key, reconciliationOwner, in)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		list, err := peer.ListRuntimePlanDocuments(ctx, key, reconciliationOwner, in.DocumentScope)
		if err != nil || len(list) != 0 || got.Version != 0 {
			t.Fatalf("recovery published an uncommitted document: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
		got, err = peer.PutRuntimeDocument(ctx, key, reconciliationOwner, in)
		if err != nil || got.Version != 1 {
			t.Fatalf("explicit retry could not create the original document: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
	})

	verifyMongoKnowledgeFilesReadback(t, writer, peer)
}

func verifyMongoKnowledgeFilesReadback(t *testing.T, writer, peer *Store) {
	t.Run("file sync recovery preserves the newer head", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-file-sync")
		in := mongoRecoveryFile(key, "file-first", "First workspace file.", 0)
		got := recoverMongoWorkerResult(t, writer, peer, "workspace file sync", func(s *Store) (storage.MemoryFileSyncResult, error) {
			return s.SyncRuntimeMemoryFile(ctx, key, reconciliationOwner, in)
		}, func(prior storage.MemoryFileSyncResult) {
			mongoWriteRecoveryFile(t, peer, key, mongoRecoveryFile(key, "file-next", "New workspace file.", prior.Head.Version))
		})
		verifyMongoReceiptWhileLocked(t, writer, peer, key, got, func(ctx context.Context, changed bool) (storage.MemoryFileSyncResult, error) {
			replay := in
			if changed {
				replay.Body = "Different submitted file."
				replay.Fingerprint = digestCredential("different-file-sync-input")
			}
			return peer.SyncRuntimeMemoryFile(ctx, key, reconciliationOwner, replay)
		})
		now, err := peer.ReadRuntimeMemoryFileHead(ctx, key, reconciliationOwner, in.MemoryFileRef)
		if err != nil || got.Head.Version != 1 || now.Version != 2 || now.Digest != digestCredential("New workspace file.") {
			t.Fatalf("readback modified the later file head: %v", err)
		}
	})
	t.Run("resolution recovery preserves a later file update", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-file-resolution")
		first := mongoRecoveryFile(key, "file-first", "Current workspace file.", 0)
		mongoWriteRecoveryFile(t, writer, key, first)
		conflict := mongoWriteRecoveryFile(t, writer, key, mongoRecoveryFile(key, "conflicting-file", "Proposed change.", 0))
		if conflict.State != "conflict" || conflict.ConflictID == "" {
			t.Fatal("expected a conflict for the stale base")
		}
		in := storage.RuntimeMemoryFileResolution{ConflictID: conflict.ConflictID, ExpectedVersion: 1, Resolution: "incoming",
			RequestID: "resolve-first", Fingerprint: digestCredential("resolve-first")}
		got := recoverMongoWorkerResult(t, writer, peer, "workspace file resolution", func(s *Store) (storage.MemoryFileSyncResult, error) {
			return s.ResolveRuntimeMemoryFileConflict(ctx, key, reconciliationOwner, in)
		}, func(prior storage.MemoryFileSyncResult) {
			mongoWriteRecoveryFile(t, peer, key, mongoRecoveryFile(key, "file-after-resolution", "Later editable file.", prior.Head.Version))
		})
		verifyMongoReceiptWhileLocked(t, writer, peer, key, got, func(ctx context.Context, changed bool) (storage.MemoryFileSyncResult, error) {
			replay := in
			if changed {
				replay.ExpectedVersion++
				replay.Fingerprint = digestCredential("different-file-resolution-input")
			}
			return peer.ResolveRuntimeMemoryFileConflict(ctx, key, reconciliationOwner, replay)
		})
		now, err := peer.ReadRuntimeMemoryFileConflict(ctx, key, reconciliationOwner, conflict.ConflictID)
		if err != nil || got.State != "resolved" || got.Head.Version != 2 || now.ResolvedVersion != 2 ||
			now.Head.Version != 3 || now.Resolution != "incoming" {
			t.Fatalf("recovery changed the resolution or newer file: %v", err)
		}
	})
	t.Run("pin recovery preserves an explicit unpin", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-file-pin")
		first := mongoRecoveryFile(key, "file-first", "File with a reversible pin.", 0)
		mongoWriteRecoveryFile(t, writer, key, first)
		before := mongoPlanControlCursor(t, peer, key)
		in := storage.MemoryFilePin{MemoryFileRef: first.MemoryFileRef, Pinned: new(true), RequestID: "pin-first"}
		in.Version = 1
		got := recoverMongoWorkerResult(t, writer, peer, "workspace file pin", func(s *Store) (storage.MemoryFilePin, error) {
			return s.PinRuntimeMemoryFileWithReceipt(ctx, key, reconciliationOwner, in)
		}, func(_ storage.MemoryFilePin) {
			next := in
			next.Pinned, next.RequestID = new(false), "unpin-later"
			if _, err := peer.PinRuntimeMemoryFileWithReceipt(ctx, key, reconciliationOwner, next); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoReceiptWhileLocked(t, writer, peer, key, got, func(ctx context.Context, changed bool) (storage.MemoryFilePin, error) {
			replay := in
			if changed {
				replay.Pinned = new(false)
			}
			return peer.PinRuntimeMemoryFileWithReceipt(ctx, key, reconciliationOwner, replay)
		})
		id := memoryRevisionID{Memory: memoryKey(keyForProject(key), in.Address()), Version: in.Version}
		count, err := peer.db.Collection(memoryFilePinCollection).CountDocuments(ctx, bson.M{"_id": id})
		if err != nil || count != 0 || got.Pinned == nil || !*got.Pinned {
			t.Fatalf("recovery brought back the released pin: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("retention restores its exact deletion count after a file update", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "knowledge-file-retention")
		first := mongoRecoveryFile(key, "file-first", "Old file for retention.", 0)
		mongoWriteRecoveryFile(t, writer, key, first)
		mongoWriteRecoveryFile(t, writer, key, mongoRecoveryFile(key, "file-next", "Current file.", 1))
		id := memoryRevisionID{Memory: memoryKey(keyForProject(key), first.Address()), Version: 1}
		update := bson.M{"$set": bson.M{"created_at": time.Now().UTC().Add(-48 * time.Hour)}}
		written, err := writer.db.Collection(memoryRevisionCollection).UpdateByID(ctx, id, update)
		if err != nil || written.ModifiedCount != 1 {
			t.Fatalf("could not age the disposable file revision: %v", err)
		}
		before := mongoPlanControlCursor(t, peer, key)
		in := storage.MemoryFileRetentionInput{Project: key.Project, FileKeepVersions: 1, FileMaxAgeHours: 24, Limit: 1,
			Apply: true, RequestID: "retention-first"}
		later := id
		later.Version = 2
		got := recoverMongoWorkerResult(t, writer, peer, "file retention", func(s *Store) (storage.MemoryFileRetentionReport, error) {
			return s.RetainRuntimeMemoryFiles(ctx, key, reconciliationOwner, in)
		}, func(_ storage.MemoryFileRetentionReport) {
			mongoWriteRecoveryFile(t, peer, key, mongoRecoveryFile(key, "file-after-retention", "New retained file.", 2))
			aged, err := peer.db.Collection(memoryRevisionCollection).UpdateByID(ctx, later, update)
			if err != nil || aged.ModifiedCount != 1 {
				t.Fatalf("could not age the newly eligible revision: %v", err)
			}
		})
		preview := in
		preview.Apply = false
		eligible, err := peer.RetainRuntimeMemoryFiles(ctx, key, reconciliationOwner, preview)
		if err != nil || eligible.Applied || eligible.FileVersions != 1 {
			t.Fatalf("preview must identify the newly eligible revision: %v", err)
		}
		verifyMongoReceiptWhileLocked(t, writer, peer, key, got, func(ctx context.Context, changed bool) (storage.MemoryFileRetentionReport, error) {
			replay := in
			if changed {
				replay.Limit++
			}
			return peer.RetainRuntimeMemoryFiles(ctx, key, reconciliationOwner, replay)
		})
		now, err := peer.ReadRuntimeMemoryFileHead(ctx, key, reconciliationOwner, first.MemoryFileRef)
		if err != nil || !got.Applied || got.FileVersions != 1 || now.Version != 3 {
			t.Fatalf("recovery changed file retention or the later head: %v", err)
		}
		count, err := peer.db.Collection(memoryRevisionCollection).CountDocuments(ctx, bson.M{"_id": id})
		if err != nil || count != 0 {
			t.Fatalf("the original old version was not deleted: %v", err)
		}
		count, err = peer.db.Collection(memoryRevisionCollection).CountDocuments(ctx, bson.M{"_id": later})
		if err != nil || count != 1 {
			t.Fatalf("replaying retention removed a newly eligible revision: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
}

func verifyMongoReceiptWhileLocked[T any](t *testing.T, writer, peer *Store, key storage.ProjectKey, original T,
	replay func(context.Context, bool) (T, error),
) {
	t.Helper()
	before := mongoPlanControlCursor(t, peer, key)
	func() {
		defer lockMongoProjectMutation(t, writer, key)()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		got, err := replay(ctx, false)
		if err != nil || !reflect.DeepEqual(got, original) {
			t.Fatalf("project lock prevented replay of the original receipt: %v", err)
		}
		_, err = replay(ctx, true)
		assertClaimFault(t, err, "CONFLICT")
	}()
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}

func mongoRecoveryMemory(key storage.ProjectKey, name string) storage.RuntimeMemoryWrite {
	return storage.RuntimeMemoryWrite{MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "project", Key: "repair/" + name},
		Body: "Original project memory.", RequestID: "remember-" + name}
}

func mongoWriteRecoveryMemory(t *testing.T, store *Store, key storage.ProjectKey, in storage.RuntimeMemoryWrite) storage.RuntimeMemoryRecord {
	t.Helper()
	got, err := store.PutRuntimeMemory(t.Context(), key, reconciliationOwner, in)
	if err != nil || got.Version < 1 {
		t.Fatalf("could not write the fixture memory: %v", err)
	}
	return got
}

func mongoRecoveryMemoryDeletion(ref storage.MemoryRef, version int) storage.RuntimeMemoryDelete {
	return storage.RuntimeMemoryDelete{MemoryRef: ref, ExpectedVersion: version, RequestID: "delete-first",
		InputSHA256: digestCredential("delete-first")}
}

func mongoRecoveryDocument(key storage.ProjectKey) storage.RuntimeDocumentDraft {
	return storage.RuntimeDocumentDraft{DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: key.Project}, Name: "handbook"},
		MediaType: "text/plain", Content: []byte("Original project handbook."), RequestID: "doc-first"}
}

func mongoRecoveryFile(key storage.ProjectKey, request, body string, version int) storage.RuntimeMemoryFileSync {
	return storage.RuntimeMemoryFileSync{MemoryFileRef: storage.MemoryFileRef{Project: key.Project, Machine: "test-machine", LogicalPath: "AGENTS.md"},
		ExpectedVersion: version, RequestID: request, Body: body, Fingerprint: digestCredential(request)}
}

func mongoWriteRecoveryFile(t *testing.T, store *Store, key storage.ProjectKey, in storage.RuntimeMemoryFileSync) storage.MemoryFileSyncResult {
	t.Helper()
	got, err := store.SyncRuntimeMemoryFile(t.Context(), key, reconciliationOwner, in)
	if err != nil || got.Head.Version < 1 {
		t.Fatalf("could not sync the fixture file: %v", err)
	}
	return got
}
