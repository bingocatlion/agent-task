// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func preparePostgresFrozenKnowledgeReplay(t *testing.T, writer, peer *Schema, key storage.ProjectKey, owner string) func(*testing.T) {
	t.Helper()
	ctx := t.Context()
	doc := postgresKnowledgeRecoveryDocument(key)
	memory := storage.RuntimeMemoryWrite{
		MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "project", Key: "repairs/frozen"},
		Body:      "Original repair", RequestID: "frozen-memory",
	}
	firstDoc, err := writer.PutRuntimeDocument(ctx, key, owner, doc)
	if err != nil {
		t.Fatal(err)
	}
	firstMemory, err := writer.PutRuntimeMemory(ctx, key, owner, memory)
	if err != nil {
		t.Fatal(err)
	}
	laterDoc := doc
	laterDoc.RequestID, laterDoc.Content = "later-frozen-doc", []byte("Later document")
	secondDoc, err := peer.PutRuntimeDocument(ctx, key, owner, laterDoc)
	if err != nil {
		t.Fatal(err)
	}
	laterMemory := memory
	laterMemory.RequestID, laterMemory.Body = "later-frozen-memory", "Later repair"
	secondMemory, err := peer.PutRuntimeMemory(ctx, key, owner, laterMemory)
	if err != nil {
		t.Fatal(err)
	}
	return func(t *testing.T) {
		ctx := t.Context()
		eventCursor := func() int64 {
			t.Helper()
			var cursor int64
			if err := peer.pool.QueryRow(ctx, "SELECT event_cursor FROM mantis.projects WHERE tenant_id=$1 AND id=$2", key.Tenant, key.Project).Scan(&cursor); err != nil {
				t.Fatal(err)
			}
			return cursor
		}
		before := eventCursor()
		lock, err := writer.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lock.Rollback(ctx) }()
		if _, _, err := lockTaskProject(ctx, lock, key); err != nil {
			t.Fatal(err)
		}
		replayCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		docReplay, err := peer.PutRuntimeDocument(replayCtx, key, owner, doc)
		if err != nil || docReplay.Version != firstDoc.Version || !docReplay.Created.Equal(firstDoc.Created) {
			t.Fatalf("could not replay the frozen document while the project writer is occupied: %v", err)
		}
		memoryReplay, err := peer.PutRuntimeMemory(replayCtx, key, owner, memory)
		if err != nil || memoryReplay.Version != firstMemory.Version || memoryReplay.Body != memory.Body {
			t.Fatalf("could not replay the frozen memory while the project writer is occupied: %v", err)
		}
		conflict := doc
		conflict.Content = laterDoc.Content
		_, err = peer.PutRuntimeDocument(replayCtx, key, owner, conflict)
		assertPostgresReviewFault(t, err, "CONFLICT")
		_, err = peer.PutRuntimeMemory(replayCtx, key, "unknown-frozen-writer", memory)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		if err := lock.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		conflict.RequestID = "new-frozen-document"
		_, err = peer.PutRuntimeDocument(ctx, key, owner, conflict)
		assertPostgresReviewFault(t, err, "STORAGE_FROZEN")
		laterMemory.RequestID = "new-frozen-memory"
		_, err = peer.PutRuntimeMemory(ctx, key, owner, laterMemory)
		assertPostgresReviewFault(t, err, "STORAGE_FROZEN")
		currentDoc, err := peer.ReadRuntimePlanDocument(ctx, key, owner, doc.DocumentRef)
		if err != nil || currentDoc.Version != secondDoc.Version || string(currentDoc.Content) != string(laterDoc.Content) {
			t.Fatalf("the frozen document changed after replay: %v", err)
		}
		currentMemory, err := peer.ReadRuntimeMemory(ctx, key, owner, memory.MemoryRef)
		if err != nil || currentMemory.Version != secondMemory.Version || currentMemory.Body != laterMemory.Body || eventCursor() != before {
			t.Fatalf("the frozen memory or event cursor changed after replay: %v", err)
		}
	}
}

func verifyPostgresKnowledgeCommandReadback(t *testing.T, writer, peer *Schema, tenant, owner string) {
	t.Helper()
	t.Run("memory write retains the original revision", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-memory-reply")
		in := storage.RuntimeMemoryWrite{MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "project", Key: "repairs/hub"},
			Body: "Original repair record.", RequestID: "memory-first"}
		first := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeMemoryRecord, error) {
			return s.putRuntimeMemoryOn(ctx, pool, key, owner, in)
		}, func(prior storage.RuntimeMemoryRecord) {
			next := in
			next.Body, next.RequestID, next.ExpectedVersion = "Later repair record.", "memory-next", &prior.Version
			if _, err := peer.PutRuntimeMemory(ctx, key, owner, next); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeMemory(ctx, key, owner, in.MemoryRef)
		if err != nil || first.Version != 1 || first.Body != in.Body || current.Version != 2 || current.Body != "Later repair record." {
			t.Fatalf("recovering the first write changed the later revision: %+v (%v)", current, err)
		}
		in.Body = "Changed arguments."
		_, err = peer.PutRuntimeMemory(ctx, key, owner, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "memory_saved", 2)
	})
	t.Run("memory recovery respects a later tombstone", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-memory-retired")
		in := storage.RuntimeMemoryWrite{MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "project", Key: "repairs/retired"},
			Body: "Retired repair record.", RequestID: "memory-retired"}
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			deleteMemory := storage.RuntimeMemoryDelete{MemoryRef: in.MemoryRef, ExpectedVersion: 1,
				RequestID: "retire-first", InputSHA256: credentialDigest("retire-first")}
			if _, err := peer.DeleteRuntimeMemory(ctx, key, owner, deleteMemory); err != nil {
				t.Fatal(err)
			}
		}}
		original, err := writer.putRuntimeMemoryOn(ctx, lost, key, owner, in)
		assertPostgresReviewFault(t, err, "NOT_FOUND")
		if original.Version != 0 || original.Body != "" {
			t.Fatal("readback disclosed a retired memory")
		}
		assertPostgresReadbackEvents(t, peer, key, "memory_saved", 1)
		assertPostgresReadbackEvents(t, peer, key, "memory_deleted", 1)
	})

	t.Run("deletion recovery preserves a recreated memory", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-delete-reply")
		in := storage.RuntimeMemoryWrite{MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "project", Key: "repairs/recreated"},
			Body: "First project memory.", RequestID: "memory-first"}
		first, err := writer.PutRuntimeMemory(ctx, key, owner, in)
		if err != nil {
			t.Fatal(err)
		}
		deletion := storage.RuntimeMemoryDelete{MemoryRef: in.MemoryRef, ExpectedVersion: first.Version,
			RequestID: "delete-first", InputSHA256: credentialDigest("delete-first")}
		deleted := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.MemoryDeletion, error) {
			return s.deleteRuntimeMemoryOn(ctx, pool, key, owner, deletion)
		}, func(storage.MemoryDeletion) {
			in.Body, in.RequestID, in.ExpectedVersion = "Recreated project memory.", "memory-recreated", &first.Version
			if _, err := peer.PutRuntimeMemory(ctx, key, owner, in); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeMemory(ctx, key, owner, in.MemoryRef)
		if err != nil || deleted.ThroughVersion != 1 || current.Version != 2 || current.Body != in.Body {
			t.Fatalf("recovering the deletion changed the recreated memory: %+v (%v)", current, err)
		}
		old := in.MemoryRef
		old.Version = 1
		_, err = peer.ReadRuntimeMemory(ctx, key, owner, old)
		assertPostgresReviewFault(t, err, "NOT_FOUND")
		assertPostgresReadbackEvents(t, peer, key, "memory_deleted", 1)
	})

	t.Run("document recovery preserves the later handbook", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-document-reply")
		in := postgresKnowledgeRecoveryDocument(key)
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.DocumentMeta, error) {
			return s.putRuntimeDocumentOn(ctx, pool, key, owner, in)
		}, func(storage.DocumentMeta) {
			next := in
			next.Content, next.RequestID = []byte("New project handbook."), "document-next"
			if _, err := peer.PutRuntimeDocument(ctx, key, owner, next); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimePlanDocument(ctx, key, owner, in.DocumentRef)
		if err != nil || original.Version != 1 || current.Version != 2 || string(current.Content) != "New project handbook." {
			t.Fatalf("recovering original metadata changed the newest document: %+v (%v)", current.DocumentMeta, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "document_saved", 2)
	})

	t.Run("document recovery rechecks a revoked credential", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-document-revoked")
		const agentID, credential = "document-writer", "postgres-fixture-document-writer"
		if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, ID: agentID,
			Name: "Document writer", Scope: "write", OwnerCredential: owner, Credential: credential}); err != nil {
			t.Fatal(err)
		}
		in := postgresKnowledgeRecoveryDocument(key)
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			if err := peer.RevokeRuntimeAgent(ctx, tenant, owner, agentID); err != nil {
				t.Fatal(err)
			}
		}}
		original, err := writer.putRuntimeDocumentOn(ctx, lost, key, credential, in)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		current, err := peer.ReadRuntimePlanDocument(ctx, key, owner, in.DocumentRef)
		if err != nil || original.Version != 0 || current.Version != 1 || string(current.Content) != string(in.Content) {
			t.Fatalf("document recovery did not enforce current authorization: %+v (%v)", current.DocumentMeta, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "document_saved", 1)
	})

	t.Run("an uncommitted document waits for an explicit retry", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-document-uncommitted")
		in := postgresKnowledgeRecoveryDocument(key)
		result, err := writer.putRuntimeDocumentOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, key, owner, in)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		docs, err := peer.ListRuntimePlanDocuments(ctx, key, owner, in.DocumentScope)
		if err != nil || result.Version != 0 || len(docs) != 0 {
			t.Fatalf("readback published an uncommitted document: %d (%v)", len(docs), err)
		}
		assertPostgresReadbackEvents(t, peer, key, "document_saved", 0)
		result, err = peer.PutRuntimeDocument(ctx, key, owner, in)
		if err != nil || result.Version != 1 {
			t.Fatalf("explicit retry did not create a first revision: %+v (%v)", result, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "document_saved", 1)
	})

	t.Run("search rebuild recovery preserves the later projection", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-search-reply")
		write := func(s *Schema, name string) {
			t.Helper()
			in := storage.RuntimeMemoryWrite{MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "project", Key: "repairs/" + name},
				RequestID: "remember-" + name, Body: "Indexed repair note " + name}
			if _, err := s.PutRuntimeMemory(ctx, key, owner, in); err != nil {
				t.Fatal(err)
			}
		}
		write(writer, "initial")
		var later storage.MemorySearchIndexReport
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.MemorySearchIndexReport, error) {
			return s.rebuildRuntimeMemorySearchOn(ctx, pool, key, owner, "rebuild-first")
		}, func(storage.MemorySearchIndexReport) {
			write(peer, "later")
			var err error
			later, err = peer.RebuildRuntimeMemorySearchWithReceipt(ctx, key, owner, "rebuild-next")
			if err != nil {
				t.Fatal(err)
			}
		})
		var projected int
		err := peer.pool.QueryRow(ctx, `SELECT count(*) FROM mantis.memory_search_projection
			WHERE tenant_id=$1 AND project_id=$2 AND complete`, key.Tenant, key.Project).Scan(&projected)
		if err != nil || original.Indexed != 1 || later.Generation <= original.Generation || later.Indexed != 2 || projected != 2 {
			t.Fatalf("recovery changed the projection or rebuild generation: %d (%v)", projected, err)
		}
		assertPostgresReadbackEvents(t, peer, key, storage.MemorySearchRebuiltEvent, 2)
	})

	verifyPostgresKnowledgeFileReadback(t, writer, peer, tenant, owner)
}

func postgresKnowledgeRecoveryDocument(key storage.ProjectKey) storage.RuntimeDocumentDraft {
	return storage.RuntimeDocumentDraft{
		DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: key.Project}, Name: "handbook"},
		MediaType:   "text/plain", Content: []byte("Original project handbook."), RequestID: "document-first",
	}
}

func verifyPostgresKnowledgeFileReadback(t *testing.T, writer, peer *Schema, tenant, owner string) {
	t.Helper()
	t.Run("file sync recovery preserves the later file head", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-file-reply")
		in := postgresKnowledgeRecoveryFile(key, "file-first", "Original workspace file.", 0)
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.MemoryFileSyncResult, error) {
			return s.syncRuntimeMemoryFileOn(ctx, pool, key, owner, in)
		}, func(prior storage.MemoryFileSyncResult) {
			next := postgresKnowledgeRecoveryFile(key, "file-next", "Later workspace file.", prior.Head.Version)
			if _, err := peer.SyncRuntimeMemoryFile(ctx, key, owner, next); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeMemoryFileHead(ctx, key, owner, in.MemoryFileRef)
		if err != nil || original.State != "applied" || original.Head.Version != 1 || current.Version != 2 ||
			current.Digest != credentialDigest("Later workspace file.") {
			t.Fatalf("recovering the first sync changed the later file: %+v (%v)", current, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "memory_saved", 2)
	})

	t.Run("pin recovery preserves a later unpin", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-file-pin")
		first := postgresKnowledgeRecoveryFile(key, "file-first", "Workspace file with a reversible pin.", 0)
		if _, err := writer.SyncRuntimeMemoryFile(ctx, key, owner, first); err != nil {
			t.Fatal(err)
		}
		in := storage.MemoryFilePin{MemoryFileRef: first.MemoryFileRef, Pinned: new(true), RequestID: "pin-first"}
		in.Version = 1
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.MemoryFilePin, error) {
			return s.pinRuntimeMemoryFileOn(ctx, pool, key, owner, in)
		}, func(storage.MemoryFilePin) {
			next := in
			next.Pinned, next.RequestID = new(false), "unpin-next"
			if _, err := peer.PinRuntimeMemoryFileWithReceipt(ctx, key, owner, next); err != nil {
				t.Fatal(err)
			}
		})
		var count int
		err := peer.pool.QueryRow(ctx, `SELECT count(*) FROM mantis.memory_file_pins
			WHERE tenant_id=$1 AND project_id=$2 AND memory_key=$3 AND version=1`,
			key.Tenant, key.Project, in.Address().Key).Scan(&count)
		if err != nil || count != 0 || original.Pinned == nil || !*original.Pinned {
			t.Fatalf("recovering the pin restored protection after unpin: %d (%v)", count, err)
		}
		assertPostgresReadbackEvents(t, peer, key, storage.MemoryFilePinEvent, 2)
	})

	t.Run("retention recovery preserves the next eligible version", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-file-retention")
		write := func(s *Schema, request, body string, version int) storage.RuntimeMemoryFileSync {
			t.Helper()
			in := postgresKnowledgeRecoveryFile(key, request, body, version)
			if _, err := s.SyncRuntimeMemoryFile(ctx, key, owner, in); err != nil {
				t.Fatal(err)
			}
			return in
		}
		file := write(writer, "file-first", "Oldest file.", 0).MemoryFileRef
		write(writer, "file-second", "Eligible next.", 1)
		write(writer, "file-third", "Current before cleanup.", 2)
		tag, err := writer.pool.Exec(ctx, `UPDATE mantis.memory_entries SET created_at=clock_timestamp() - (3-version)*interval '2 days'
			WHERE tenant_id=$1 AND project_id=$2 AND scope='file' AND memory_key=$3 AND version IN (1,2)`,
			key.Tenant, key.Project, file.Address().Key)
		if err != nil || tag.RowsAffected() != 2 {
			t.Fatalf("could not age both fixture versions: %v", err)
		}
		in := storage.MemoryFileRetentionInput{Project: key.Project, FileKeepVersions: 1, FileMaxAgeHours: 24, Limit: 1,
			Apply: true, RequestID: "retention-first"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.MemoryFileRetentionReport, error) {
			return s.retainRuntimeMemoryFilesOn(ctx, pool, key, owner, in)
		}, func(storage.MemoryFileRetentionReport) {
			write(peer, "file-fourth", "Latest after cleanup.", 3)
		})
		current, err := peer.ReadRuntimeMemoryFileHead(ctx, key, owner, file)
		if err != nil || current.Version != 4 || !original.Applied || original.FileVersions != 1 {
			t.Fatalf("recovery changed the cleanup result or latest version: %+v (%v)", current, err)
		}
		old := file.Address()
		old.Version = 1
		_, err = peer.ReadRuntimeMemory(ctx, key, owner, old)
		assertPostgresReviewFault(t, err, "NOT_FOUND")
		old.Version = 2
		retained, err := peer.ReadRuntimeMemory(ctx, key, owner, old)
		if err != nil || retained.Body != "Eligible next." {
			t.Fatalf("readback applied a second cleanup: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_applied", 1)
	})

	t.Run("conflict resolution recovery preserves the later sync", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "knowledge-file-resolution")
		first := postgresKnowledgeRecoveryFile(key, "file-first", "Current instructions.", 0)
		if _, err := writer.SyncRuntimeMemoryFile(ctx, key, owner, first); err != nil {
			t.Fatal(err)
		}
		incoming := postgresKnowledgeRecoveryFile(key, "file-proposed", "Proposed replacement.", 0)
		conflict, err := writer.SyncRuntimeMemoryFile(ctx, key, owner, incoming)
		if err != nil || conflict.State != "conflict" || conflict.ConflictID == "" {
			t.Fatalf("fixture did not produce a real conflict: %+v (%v)", conflict, err)
		}
		in := storage.RuntimeMemoryFileResolution{ConflictID: conflict.ConflictID, ExpectedVersion: 1,
			Resolution: "incoming", RequestID: "resolve-first", Fingerprint: credentialDigest("resolve-first")}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.MemoryFileSyncResult, error) {
			return s.resolveRuntimeMemoryFileConflictOn(ctx, pool, key, owner, in)
		}, func(prior storage.MemoryFileSyncResult) {
			next := postgresKnowledgeRecoveryFile(key, "file-next", "Updated after approval.", prior.Head.Version)
			if _, err := peer.SyncRuntimeMemoryFile(ctx, key, owner, next); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeMemoryFileConflict(ctx, key, owner, conflict.ConflictID)
		if err != nil || original.Head.Version != 2 || original.State != "resolved" || current.ResolvedVersion != 2 ||
			current.Resolution != "incoming" || current.Head.Version != 3 {
			t.Fatalf("recovering the decision changed the later sync: %+v (%v)", current.Head, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "memory_file_conflict_resolved", 1)
	})

}

func postgresKnowledgeRecoveryFile(key storage.ProjectKey, request, body string, version int) storage.RuntimeMemoryFileSync {
	return storage.RuntimeMemoryFileSync{MemoryFileRef: storage.MemoryFileRef{Project: key.Project, Machine: "test-machine", LogicalPath: "AGENTS.md"},
		ExpectedVersion: version, RequestID: request, Body: body, Fingerprint: credentialDigest(request)}
}
