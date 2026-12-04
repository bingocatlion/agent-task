// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoMemoryFileSyncGuardsTheCurrentVersionAndSealsConflicts(t *testing.T) {
	// given
	ref := storage.MemoryFileRef{Project: claimProject.Project, Machine: "desk", LogicalPath: "src/memory/handoff.md"}
	in := storage.RuntimeMemoryFileSync{MemoryFileRef: ref, Body: "Protected workspace text", RequestID: "file-1", Fingerprint: strings.Repeat("a", 64)}
	const owner = "fixture-owner"
	ring := graphFixtureKeyring(t)
	p := keyForProject(claimProject)
	tag, err := ring.VerificationTag(ring.ActiveID(), planContentNamespace(p)+"\x00"+p.Project)
	if err != nil {
		t.Fatal(err)
	}
	ok := mongoWriteAccepted()
	ownerWrites := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(planContentKeyCollection),
		reflectMongoValue(bson.M{"tag": tag}))
	store, commands := mockTaskStore(t, append(slices.Clone(ownerWrites), findTasksReply(memoryHeadCollection), ok, ok, ok, ok, ok, ok)...)
	store.contentKeys = ring

	// when
	first, err := store.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, in)

	// then
	if err != nil || first.State != "applied" || first.Head != storage.FileMemoryHead(1, 0, in.Body) ||
		len(*commands) != 13 || (*commands)[12].CommandName != "commitTransaction" {
		t.Fatalf("initial workspace file was not published: %+v (%v)", first, err)
	}
	if bytes.Contains((*commands)[7].Command, []byte(in.Body)) || bytes.Contains((*commands)[11].Command, []byte(in.Body)) ||
		(*commands)[7].Command.Lookup("txnNumber").AsInt64() != (*commands)[11].Command.Lookup("txnNumber").AsInt64() {
		t.Fatal("plaintext left the process or the receipt escaped the file transaction")
	}
	row := handoffReceiptFromInsert[memoryRevision](t, (*commands)[7].Command)
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*commands)[11].Command)
	head := memoryHead{ID: row.ID.Memory, Version: 1, Author: row.Author, Updated: claimTime}
	openCurrent := append(slices.Clone(ownerWrites), findTasksReply(memoryHeadCollection, head),
		findTasksReply(memoryRevisionCollection, row), findTasksReply(planContentKeyCollection, bson.M{"tag": tag}))

	t.Run("original delivery replays without loading the file", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, receipt), ok)...)
		got, err := peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, in)
		if err != nil || got != first || len(*seen) != 5 || (*seen)[4].CommandName != "commitTransaction" {
			t.Fatalf("file receipt did not replay: %+v (%v)", got, err)
		}
	})

	t.Run("same request ID with a different fingerprint cannot overwrite", func(t *testing.T) {
		changed := in
		changed.Fingerprint = strings.Repeat("d", 64)
		peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, receipt), ok)...)
		_, err := peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, changed)
		assertClaimFault(t, err, "CONFLICT")
		if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("a mismatched replay reached the file")
		}
	})

	t.Run("damaged receipt does not escape as a sync result", func(t *testing.T) {
		bad := receipt
		bad.Body, err = json.Marshal(storage.MemoryFileSyncResult{State: "unknown", Head: first.Head})
		if err != nil {
			t.Fatal(err)
		}
		peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, bad), ok)...)
		got, err := peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, in)
		if err == nil || got.State != "" || len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("corrupt receipt was accepted")
		}
	})

	t.Run("offline edit registers an encrypted candidate while preserving the current head", func(t *testing.T) {
		stale := in
		stale.Body, stale.RequestID, stale.Fingerprint = "Offline edit that must not overwrite", "file-2", strings.Repeat("b", 64)
		upsert := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "upserted", Value: bson.A{bson.M{"index": 0}}}}
		peer, seen := mockTaskStore(t, append(slices.Clone(openCurrent), upsert, ok, ok, ok, ok)...)
		peer.contentKeys = ring
		got, err := peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, stale)
		wantID := storage.FileMemoryConflictID(ref, 0, 1, digestCredential(stale.Body))
		if err != nil || got.State != "conflict" || got.Head != first.Head || got.ConflictID != wantID ||
			len(*seen) != 14 || (*seen)[13].CommandName != "commitTransaction" {
			t.Fatalf("offline edit did not enter review: %+v (%v)", got, err)
		}
		cmd := (*seen)[9].Command
		if cmd.Lookup("update").StringValue() != memoryFileConflictCollection || bytes.Contains(cmd, []byte(stale.Body)) ||
			mongoUpdateFields(t, cmd).Lookup("$setOnInsert", "incoming").Type != bson.TypeBinary {
			t.Fatal("candidate was not protected in the conflict catalog")
		}
		original := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[12].Command)
		peer, _ = mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, original), ok)...)
		replayed, err := peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, stale)
		if err != nil || replayed != got {
			t.Fatal("conflict receipt did not return the original candidate")
		}

		duplicate := stale
		duplicate.RequestID = "repeat-candidate-new-request"
		peer, seen = mockTaskStore(t, append(slices.Clone(openCurrent), ok, ok, ok)...)
		peer.contentKeys = ring
		repeated, err := peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, duplicate)
		if err != nil || repeated != got || len(*seen) != 12 || (*seen)[10].Command.Lookup("insert").StringValue() != receiptCollection {
			t.Fatal("same candidate was opened twice or emitted a duplicate event")
		}
	})

	t.Run("write requires Owner and a shared key", func(t *testing.T) {
		agent, seen := mockTaskStore(t, append(claimFenceReplies()[:3:3], ok)...)
		_, err := agent.SyncRuntimeMemoryFile(t.Context(), claimProject, "fixture-worker", in)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("Agent reached the workspace receipt")
		}
		noKey, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection), ok)...)
		_, err = noKey.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, in)
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("missing keyring did not prevent the workspace write")
		}
	})

	t.Run("identical text is unchanged and unpublished version is rejected", func(t *testing.T) {
		noChange := in
		noChange.RequestID = "identical-text"
		peer, seen := mockTaskStore(t, append(slices.Clone(openCurrent), ok, ok)...)
		peer.contentKeys = ring
		got, err := peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, noChange)
		if err != nil || got.State != "unchanged" || got.Head != first.Head || len(*seen) != 11 ||
			(*seen)[9].Command.Lookup("insert").StringValue() != receiptCollection {
			t.Fatalf("matching text wrote a new version: %+v (%v)", got, err)
		}
		future := in
		future.ExpectedVersion = 2
		peer, seen = mockTaskStore(t, append(slices.Clone(openCurrent), ok)...)
		peer.contentKeys = ring
		_, err = peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, future)
		assertClaimFault(t, err, "CONFLICT")
		if len(*seen) != 10 || (*seen)[9].CommandName != "abortTransaction" {
			t.Fatal("unpublished base version started a file write")
		}
	})

	t.Run("head error aborts the sync and file read rejects non-Owner", func(t *testing.T) {
		failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		peer, seen := mockTaskStore(t, append(slices.Clone(ownerWrites), failure, ok)...)
		peer.contentKeys = ring
		result, err := peer.SyncRuntimeMemoryFile(t.Context(), claimProject, owner, in)
		if err == nil || result.State != "" || (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
			t.Fatal("head read failure permitted a sync")
		}
		workerRead := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: p}))
		peer, seen = mockTaskStore(t, append(workerRead, ok)...)
		_, err = peer.ReadRuntimeMemoryFileHead(t.Context(), claimProject, "fixture-worker", ref)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("Agent reached protected file metadata")
		}
	})

	t.Run("head reports the exact visible version and digest", func(t *testing.T) {
		ownerReads := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}))
		peer, _ := mockTaskStore(t, append(ownerReads, findTasksReply(memoryHeadCollection, head),
			findTasksReply(memoryRevisionCollection, row), findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), ok)...)
		peer.contentKeys = ring
		got, err := peer.ReadRuntimeMemoryFileHead(t.Context(), claimProject, owner, ref)
		if err != nil || got != first.Head {
			t.Fatalf("file head did not match its original revision: %+v (%v)", got, err)
		}
	})
}

func TestMongoMemoryFileCommandsRejectInvalidCoordinates(t *testing.T) {
	store := &Store{}
	ref := storage.MemoryFileRef{Project: claimProject.Project, Machine: "desk", LogicalPath: "../AGENTS.md"}
	_, err := store.ReadRuntimeMemoryFileHead(t.Context(), claimProject, "fixture-owner", ref)
	assertClaimFault(t, err, "VALIDATION")
	_, err = store.SyncRuntimeMemoryFile(t.Context(), claimProject, "fixture-owner", storage.RuntimeMemoryFileSync{MemoryFileRef: ref})
	assertClaimFault(t, err, "VALIDATION")
	_, err = store.ReadRuntimeMemoryFileConflict(t.Context(), claimProject, "fixture-owner", "../")
	assertClaimFault(t, err, "VALIDATION")
	_, err = store.ListRuntimeMemoryFileConflicts(t.Context(), claimProject, "fixture-owner", "./", "")
	assertClaimFault(t, err, "VALIDATION")
	_, err = store.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, "fixture-owner", storage.RuntimeMemoryFileResolution{ExpectedVersion: -1})
	assertClaimFault(t, err, "VALIDATION")
}
