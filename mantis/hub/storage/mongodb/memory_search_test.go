// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoMemorySearchRebuildProtectsTermsAndKeepsStaleFallback(t *testing.T) {
	// given
	p := keyForProject(claimProject)
	ring := graphFixtureKeyring(t)
	tag, err := ring.VerificationTag(ring.ActiveID(), planContentNamespace(p)+"\x00"+p.Project)
	if err != nil {
		t.Fatal(err)
	}
	makeEntry := func(key, body string) (memoryHead, memoryRevision) {
		t.Helper()
		id := memoryKey(p, storage.MemoryRef{Project: p.Project, Scope: "project", Key: key})
		head := memoryHead{ID: id, Version: 3, Author: "agent", Updated: claimTime}
		row := memoryRevision{ID: memoryRevisionID{Memory: id, Version: 3}, Author: head.Author, Created: head.Updated, Size: len(body)}
		binding, err := memoryContentBinding(row.ID, row.Author, row.Created)
		if err != nil {
			t.Fatal(err)
		}
		row.Content, err = ring.Seal(planContentNamespace(p), p.Project, binding, []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		return head, row
	}
	const text = "visible fallback"
	head, row := makeEntry("notes/b", "A visible fallback body")
	ok := mongoWriteAccepted()
	owner := append(ownerReviewFence(), findTasksReply(planContentKeyCollection))
	rebuild := append(slices.Clone(owner), findTasksReply(memoryHeadCollection, head), findTasksReply(memoryRevisionCollection, row),
		findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), ok, ok)
	store, seen := mockTaskStore(t, rebuild...)
	store.contentKeys = ring

	// when
	report, err := store.RebuildRuntimeMemorySearch(t.Context(), claimProject, "fixture-owner")

	// then
	if err != nil || report.Project != p.Project || report.Generation != 7 || report.Indexed != 1 ||
		len(*seen) != 9 || (*seen)[8].CommandName != "commitTransaction" {
		t.Fatalf("projection did not rebuild in the Owner transaction: %+v (%v)", report, err)
	}
	projection := mongoUpdateFields(t, (*seen)[7].Command).Lookup("$set", "search").Document()
	if projection.Lookup("version").AsInt64() != 3 || !projection.Lookup("complete").Boolean() ||
		projection.Lookup("key_id").StringValue() != ring.ActiveID() ||
		projection.Lookup("terms").Type != bson.TypeArray || bytes.Contains((*seen)[7].Command, []byte(text)) {
		t.Fatal("projection did not store only scoped, keyed terms for the current revision")
	}

	t.Run("no current shared memories is a successful empty rebuild", func(t *testing.T) {
		peer, commands := mockTaskStore(t, append(slices.Clone(owner), findTasksReply(memoryHeadCollection), ok)...)
		peer.contentKeys = ring
		report, err := peer.RebuildRuntimeMemorySearch(t.Context(), claimProject, "fixture-owner")
		if err != nil || report.Indexed != 0 || report.Generation != 7 || len(*commands) != 6 || (*commands)[5].CommandName != "commitTransaction" {
			t.Fatalf("empty index rebuild did not complete: %+v (%v)", report, err)
		}
		for _, command := range *commands {
			if command.CommandName == "findAndModify" && command.Command.Lookup("findAndModify").StringValue() == planContentKeyCollection {
				t.Fatal("rebuilding an empty search index registered a content key")
			}
		}
	})

	t.Run("private memories cannot enter the shared index", func(t *testing.T) {
		private := head
		private.ID.Scope, private.ID.Owner = "agent", "other-agent"
		peer, commands := mockTaskStore(t, append(slices.Clone(owner), findTasksReply(memoryHeadCollection, private), ok)...)
		peer.contentKeys = ring
		report, err := peer.RebuildRuntimeMemorySearch(t.Context(), claimProject, "fixture-owner")
		if err == nil || report.Indexed != 0 || len(*commands) != 6 || (*commands)[5].CommandName != "abortTransaction" {
			t.Fatal("private head was used for indexing")
		}
	})

	t.Run("failed head update cannot publish a rebuild report", func(t *testing.T) {
		missing := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}}
		peer, commands := mockTaskStore(t, append(slices.Clone(rebuild[:7]), missing, ok)...)
		peer.contentKeys = ring
		report, err := peer.RebuildRuntimeMemorySearch(t.Context(), claimProject, "fixture-owner")
		if err == nil || report.Project != "" || len(*commands) != 9 || (*commands)[8].CommandName != "abortTransaction" {
			t.Fatal("failed projection write appeared committed")
		}
	})

	t.Run("Agent cannot rebuild the search index", func(t *testing.T) {
		peer, _ := mockTaskStore(t, append(claimFenceReplies()[:3:3], ok)...)
		_, err := peer.RebuildRuntimeMemorySearch(t.Context(), claimProject, "fixture-worker")
		assertClaimFault(t, err, "FORBIDDEN")
	})

	t.Run("stale candidates are checked against the original body", func(t *testing.T) {
		mismatch, mismatchRow := makeEntry("notes/a", "Irrelevant body")
		peer, read := mockTaskStore(t, append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}),
			findTasksReply(memoryHeadCollection, mismatch, head), findTasksReply(memoryRevisionCollection, mismatchRow),
			findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), findTasksReply(memoryRevisionCollection, row), ok)...)
		peer.contentKeys = ring
		var found []storage.RuntimeMemoryRecord
		err := peer.WalkRuntimeMemoryCatalog(t.Context(), claimProject, "fixture-owner", storage.MemoryCatalogFilter{SearchText: text, Limit: 1},
			func(record storage.RuntimeMemoryRecord) (bool, error) {
				found = append(found, record)
				return true, nil
			})
		if err != nil || len(found) != 1 || found[0].Key != head.ID.Key || len(*read) != 8 {
			t.Fatalf("candidate budget was applied before plaintext matching: %v", err)
		}
		command := (*read)[3].Command
		if bytes.Contains(command, []byte(text)) || !bytes.Contains(command, []byte("$all")) ||
			!bytes.Contains(command, []byte("search.version")) || !bytes.Contains(command, []byte("search.key_tag")) ||
			command.Lookup("limit").Type != 0 {
			t.Fatal("search query exposed plaintext or excluded stale projections")
		}
	})
}
