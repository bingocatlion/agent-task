// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoMemoryCatalogReturnsOnlyCurrentVersionsAfterCursor(t *testing.T) {
	// given
	p := keyForProject(claimProject)
	id := memoryKey(p, storage.MemoryRef{Project: p.Project, Scope: "project", Key: "notes/b"})
	head := memoryHead{ID: id, Version: 3, Retired: 1, Author: "agent", Updated: claimTime}
	ring := graphFixtureKeyring(t)
	row := memoryRevision{ID: memoryRevisionID{Memory: id, Version: 3}, Author: head.Author, Created: claimTime}
	body := "Visible catalog entry"
	row.Size = len(body)
	binding, err := memoryContentBinding(row.ID, row.Author, row.Created)
	if err != nil {
		t.Fatal(err)
	}
	row.Content, err = ring.Seal(planContentNamespace(p), p.Project, binding, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	tag, err := ring.VerificationTag(ring.ActiveID(), planContentNamespace(p)+"\x00"+p.Project)
	if err != nil {
		t.Fatal(err)
	}
	filter := storage.MemoryCatalogFilter{Scope: "project", KeyPrefix: "notes/", Limit: 1,
		After: &storage.MemoryCatalogAnchor{Time: claimTime.UnixMilli(), Scope: "project", Key: "notes/a"}}
	since := claimTime.Add(-time.Second)
	filter.UpdatedAfter = &since
	replies := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: p}), findTasksReply(memoryHeadCollection, head),
		findTasksReply(memoryRevisionCollection, row), findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), mongoWriteAccepted())
	store, seen := mockTaskStore(t, replies...)
	store.contentKeys = ring
	var visited []storage.RuntimeMemoryRecord

	// when
	err = store.WalkRuntimeMemoryCatalog(t.Context(), claimProject, "fixture-worker", filter, func(record storage.RuntimeMemoryRecord) (bool, error) {
		visited = append(visited, record)
		return true, nil
	})

	// then
	if err != nil || len(visited) != 1 || visited[0].MemoryRef != id.ref(3) || visited[0].Body != body ||
		len(*seen) != 8 || (*seen)[7].CommandName != "commitTransaction" {
		t.Fatalf("catalog did not return the exact visible head: %v", err)
	}
	query := (*seen)[4].Command
	predicate := query.Lookup("filter").Document()
	if query.Lookup("find").StringValue() != memoryHeadCollection || query.Lookup("limit").AsInt64() != 1 ||
		query.Lookup("sort", "updated_at").AsInt64() != -1 || query.Lookup("sort", "_id.key").AsInt64() != 1 ||
		predicate.Lookup("_id.tenant").StringValue() != p.Tenant || !bytes.Contains(predicate, []byte("notes/a")) ||
		!bytes.Contains(predicate, []byte("$retired")) || (*seen)[5].Command.Lookup("filter", "_id", "version").AsInt64() != 3 {
		t.Fatal("catalog did not paginate only current, visible revisions")
	}

	t.Run("visitor errors are returned without retry or commit", func(t *testing.T) {
		peer, commands := mockTaskStore(t, replies...)
		peer.contentKeys = ring
		expected := errors.New("visitor stopped")
		calls := 0
		err := peer.WalkRuntimeMemoryCatalog(t.Context(), claimProject, "fixture-worker", filter, func(storage.RuntimeMemoryRecord) (bool, error) {
			calls++
			return false, expected
		})
		if !errors.Is(err, expected) || calls != 1 || len(*commands) != 8 || (*commands)[7].CommandName != "abortTransaction" {
			t.Fatalf("visitor error was swallowed or replayed: %v, %d calls", err, calls)
		}
	})

	t.Run("a transient commit error cannot replay a visitor", func(t *testing.T) {
		transient := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 251}, {Key: "errorLabels", Value: bson.A{"TransientTransactionError"}}}
		peer, _ := mockTaskStore(t, append(slices.Clone(replies[:7]), transient)...)
		peer.contentKeys = ring
		calls := 0
		err := peer.WalkRuntimeMemoryCatalog(t.Context(), claimProject, "fixture-worker", filter, func(storage.RuntimeMemoryRecord) (bool, error) {
			calls++
			return false, nil
		})
		if err == nil || calls != 1 {
			t.Fatalf("commit error did not stop after the first visit: %v, %d calls", err, calls)
		}
	})

	t.Run("private candidates cannot be read by another Agent", func(t *testing.T) {
		private := head
		private.ID.Scope, private.ID.Owner = "agent", "other-agent"
		peer, commands := mockTaskStore(t, append(slices.Clone(replies[:4]), findTasksReply(memoryHeadCollection, private), mongoWriteAccepted())...)
		err := peer.WalkRuntimeMemoryCatalog(t.Context(), claimProject, "fixture-worker", storage.MemoryCatalogFilter{}, func(storage.RuntimeMemoryRecord) (bool, error) {
			t.Fatal("unauthorized content reached visitor")
			return false, nil
		})
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*commands) != 6 || (*commands)[5].CommandName != "abortTransaction" {
			t.Fatal("private head reached a payload read")
		}
	})

	t.Run("Agent cannot walk backups", func(t *testing.T) {
		peer, commands := mockTaskStore(t, append(slices.Clone(replies[:4]), mongoWriteAccepted())...)
		err := peer.WalkRuntimeMemoryCatalog(t.Context(), claimProject, "fixture-worker", storage.MemoryCatalogFilter{IncludeFiles: true},
			func(storage.RuntimeMemoryRecord) (bool, error) {
				t.Fatal("Agent received a backup")
				return false, nil
			})
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*commands) != 5 || (*commands)[4].CommandName != "abortTransaction" {
			t.Fatal("backup request queried the catalog without Owner authority")
		}
	})

	t.Run("bad or retired catalog rows cannot reach the visitor", func(t *testing.T) {
		retired := head
		retired.Retired = retired.Version
		wrongTime := row
		wrongTime.Created = wrongTime.Created.Add(time.Second)
		failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		for _, tt := range []struct {
			name    string
			results []bson.D
		}{
			{"query failure", []bson.D{failure}},
			{"invalid head shape", []bson.D{findTasksReply(memoryHeadCollection, bson.M{"_id": "stray"})}},
			{"retired head", []bson.D{findTasksReply(memoryHeadCollection, retired)}},
			{"missing exact revision", []bson.D{findTasksReply(memoryHeadCollection, head), findTasksReply(memoryRevisionCollection)}},
			{"revision time does not match cursor", []bson.D{findTasksReply(memoryHeadCollection, head), findTasksReply(memoryRevisionCollection, wrongTime)}},
		} {
			t.Run(tt.name, func(t *testing.T) {
				input := append(slices.Clone(replies[:4]), tt.results...)
				peer, commands := mockTaskStore(t, append(input, mongoWriteAccepted())...)
				peer.contentKeys = ring
				err := peer.WalkRuntimeMemoryCatalog(t.Context(), claimProject, "fixture-worker", filter, func(storage.RuntimeMemoryRecord) (bool, error) {
					t.Fatal("invalid catalog row reached the visitor")
					return false, nil
				})
				if err == nil || (*commands)[len(*commands)-1].CommandName != "abortTransaction" {
					t.Fatal("invalid catalog did not abort")
				}
			})
		}
	})
}

func TestMongoMemoryCatalogRejectsMalformedPage(t *testing.T) {
	store := &Store{}
	for _, filter := range []storage.MemoryCatalogFilter{
		{Limit: -1},
		{KeyPrefix: "../"},
		{After: &storage.MemoryCatalogAnchor{Scope: "agent", Key: "missing-owner"}},
	} {
		err := store.WalkRuntimeMemoryCatalog(t.Context(), claimProject, "fixture-owner", filter,
			func(storage.RuntimeMemoryRecord) (bool, error) { return false, nil })
		assertClaimFault(t, err, "VALIDATION")
	}
}
