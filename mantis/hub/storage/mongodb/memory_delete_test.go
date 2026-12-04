// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"encoding/json"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoMemoryDeletionHidesOldRevisionAndKeepsNewHistory(t *testing.T) {
	// given
	lease, task := leaseFixture()
	p := task.ID.Scope
	ref := storage.MemoryRef{Project: p.Project, Scope: "task", TaskID: lease.TaskID, Key: "notes/qa"}
	id := memoryKey(p, ref)
	head := memoryHead{ID: id, Version: 1, Author: task.Value.Holder, Updated: claimTime}
	in := storage.RuntimeMemoryDelete{MemoryRef: ref, ExpectedVersion: 1, RequestID: "delete-memory", InputSHA256: strings.Repeat("a", 64),
		ClaimToken: lease.ClaimToken, LeaseGeneration: lease.LeaseGeneration}
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection),
		findTasksReply(memoryHeadCollection, head), findTasksReply(taskCollection, task), ok, ok, ok, ok, ok, ok, ok)...)

	// when
	deleted, err := store.DeleteRuntimeMemory(t.Context(), claimProject, lease.Credential, in)

	// then
	if err != nil || deleted.MemoryRef != ref || deleted.ThroughVersion != 1 || !deleted.DeletedAt.Equal(claimTime) ||
		len(*commands) != 15 || (*commands)[14].CommandName != "commitTransaction" {
		t.Fatalf("memory deletion did not commit: %+v (%v)", deleted, err)
	}
	update := mongoUpdateFields(t, (*commands)[10].Command)
	if update.Lookup("$set", "retired").AsInt64() != 1 || update.Lookup("$unset", "search").Type != bson.TypeString ||
		(*commands)[10].Command.Lookup("txnNumber").AsInt64() != (*commands)[13].Command.Lookup("txnNumber").AsInt64() ||
		(*commands)[10].Command.Lookup("update").StringValue() != memoryHeadCollection {
		t.Fatal("tombstone and its receipt escaped the same transaction")
	}
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*commands)[13].Command)
	replay, seen := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, receipt), ok)...)
	same, err := replay.DeleteRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
	if err != nil || same != deleted || len(*seen) != 7 || (*seen)[6].CommandName != "commitTransaction" {
		t.Fatalf("could not reconcile the original delete without reapplying it: %v", err)
	}

	t.Run("same request ID cannot delete a different version", func(t *testing.T) {
		different := in
		different.InputSHA256 = strings.Repeat("b", 64)
		peer, _ := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, receipt), ok)...)
		_, err := peer.DeleteRuntimeMemory(t.Context(), claimProject, lease.Credential, different)
		assertClaimFault(t, err, "CONFLICT")
	})

	t.Run("receipt cannot describe another memory", func(t *testing.T) {
		foreign := deleted
		foreign.Key = "other/memory"
		moved := receipt
		moved.Body, err = json.Marshal(foreign)
		if err != nil {
			t.Fatal(err)
		}
		peer, _ := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, moved), ok)...)
		result, err := peer.DeleteRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
		if err == nil || result.ThroughVersion != 0 {
			t.Fatal("receipt returned a deletion for a different key")
		}
	})

	for _, tt := range []struct {
		name string
		edit func(*memoryHead)
		code string
	}{
		{"deleted again", func(head *memoryHead) { head.Retired = 1 }, "NOT_FOUND"},
		{"foreign author", func(head *memoryHead) { head.Author = "peer-agent" }, "FORBIDDEN"},
		{"stale version", func(head *memoryHead) { head.Version = 2 }, "CONFLICT"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			current := head
			tt.edit(&current)
			peer, seen := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection),
				findTasksReply(memoryHeadCollection, current), ok)...)
			_, err := peer.DeleteRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
			assertClaimFault(t, err, tt.code)
			if len(*seen) != 8 || (*seen)[7].CommandName != "abortTransaction" {
				t.Fatal("rejected deletion reached the tombstone")
			}
		})
	}

	t.Run("expired generation cannot write a tombstone", func(t *testing.T) {
		stale := in
		stale.LeaseGeneration++
		peer, seen := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection),
			findTasksReply(memoryHeadCollection, head), findTasksReply(taskCollection, task), ok)...)
		_, err := peer.DeleteRuntimeMemory(t.Context(), claimProject, lease.Credential, stale)
		assertClaimFault(t, err, "LEASE_LOST")
		if len(*seen) != 9 || (*seen)[8].CommandName != "abortTransaction" {
			t.Fatal("stale claim generation reached the tombstone")
		}
	})

	t.Run("a missing fenced head aborts before publishing the deletion", func(t *testing.T) {
		missing := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}}
		peer, seen := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection),
			findTasksReply(memoryHeadCollection, head), findTasksReply(taskCollection, task), ok, ok, missing, ok)...)
		result, err := peer.DeleteRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
		if err == nil || result.ThroughVersion != 0 || len(*seen) != 12 || (*seen)[11].CommandName != "abortTransaction" {
			t.Fatal("write failure returned an uncommitted deletion")
		}
	})

	// A later explicit write preserves the original retirement boundary.
	recreated := head
	recreated.Version, recreated.Retired = 2, 1
	ownerRead := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}))
	t.Run("fully retired history is empty", func(t *testing.T) {
		retired := head
		retired.Retired = head.Version
		peer, seen := mockTaskStore(t, append(ownerRead[:len(ownerRead):len(ownerRead)], findTasksReply(memoryHeadCollection, retired), ok)...)
		rows, err := peer.ListRuntimeMemoryHistory(t.Context(), claimProject, "fixture-owner", ref, "")
		if err != nil || len(rows) != 0 || len(*seen) != 5 || (*seen)[4].CommandName != "commitTransaction" {
			t.Fatalf("history expanded a tombstone: %v", err)
		}
	})

	t.Run("history does not continue after a head read failure", func(t *testing.T) {
		failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		peer, seen := mockTaskStore(t, append(ownerRead[:len(ownerRead):len(ownerRead)], failure, ok)...)
		rows, err := peer.ListRuntimeMemoryHistory(t.Context(), claimProject, "fixture-owner", ref, "")
		if err == nil || len(rows) != 0 || len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("failed head lookup reached the revision catalog")
		}
	})

	t.Run("exact retired version is denied before reading its body", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(ownerRead[:len(ownerRead):len(ownerRead)], findTasksReply(memoryHeadCollection, recreated), ok)...)
		_, err := peer.ReadRuntimeMemory(t.Context(), claimProject, "fixture-owner", id.ref(1))
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("retired read contacted the body collection")
		}
	})

	t.Run("history returns only visible matching revisions", func(t *testing.T) {
		ring := graphFixtureKeyring(t)
		tag, err := ring.VerificationTag(ring.ActiveID(), planContentNamespace(p)+"\x00"+p.Project)
		if err != nil {
			t.Fatal(err)
		}
		row := memoryRevision{ID: memoryRevisionID{Memory: id, Version: 2}, Author: head.Author, Created: claimTime}
		body := "Recreated memory"
		row.Size = len(body)
		binding, err := memoryContentBinding(row.ID, row.Author, row.Created)
		if err != nil {
			t.Fatal(err)
		}
		row.Content, err = ring.Seal(planContentNamespace(p), p.Project, binding, []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		peer, seen := mockTaskStore(t, append(ownerRead[:len(ownerRead):len(ownerRead)], findTasksReply(memoryHeadCollection, recreated),
			findTasksReply(memoryRevisionCollection, row), findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), ok)...)
		peer.contentKeys = ring
		rows, err := peer.ListRuntimeMemoryHistory(t.Context(), claimProject, "fixture-owner", ref, "RECREATED")
		if err != nil || len(rows) != 1 || rows[0].Version != 2 || rows[0].Body != body || len(*seen) != 7 {
			t.Fatalf("visible history did not round trip: %v", err)
		}
		filter := (*seen)[4].Command.Lookup("filter").Document()
		if filter.Lookup("_id.tenant").StringValue() != p.Tenant || filter.Lookup("_id.project").StringValue() != p.Project ||
			filter.Lookup("_id.task").StringValue() != lease.TaskID || filter.Lookup("_id.version", "$gt").AsInt64() != 1 ||
			filter.Lookup("_id.version", "$lte").AsInt64() != 2 {
			t.Fatal("history query did not enforce its scoped tombstone and upper bound")
		}

		t.Run("unexpected retired candidate is rejected before decryption", func(t *testing.T) {
			retired := row
			retired.ID.Version = 1
			peer, seen := mockTaskStore(t, append(ownerRead[:len(ownerRead):len(ownerRead)], findTasksReply(memoryHeadCollection, recreated),
				findTasksReply(memoryRevisionCollection, retired), ok)...)
			peer.contentKeys = ring
			rows, err := peer.ListRuntimeMemoryHistory(t.Context(), claimProject, "fixture-owner", ref, "")
			if err == nil || len(rows) != 0 || len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
				t.Fatal("history trusted a row outside the requested range")
			}
		})
	})
}
