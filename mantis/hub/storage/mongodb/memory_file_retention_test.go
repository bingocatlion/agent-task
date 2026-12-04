// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoMemoryFileRetentionPreviewsAndDeletesOnlyScopedCandidates(t *testing.T) {
	// given
	const owner = "fixture-owner"
	p := keyForProject(claimProject)
	ref := storage.MemoryFileRef{Project: p.Project, Machine: "desk", LogicalPath: "memory/notes.md", Version: 2}
	id := memoryRevisionID{Memory: memoryKey(p, ref.Address()), Version: ref.Version}
	eligible := bson.M{"_id": id, "created_at": claimTime.Add(-48 * time.Hour), "newer": 3, "current": 8, "retired": 4}
	ok := mongoWriteAccepted()
	replies := append(ownerReviewFence(), findTasksReply(memoryRevisionCollection, eligible))
	store, seen := mockTaskStore(t, append(slices.Clone(replies), ok)...)
	in := storage.MemoryFileRetentionInput{Project: p.Project, FileKeepVersions: 3, FileMaxAgeHours: 24, Limit: 2}

	// when
	preview, err := store.RetainRuntimeMemoryFiles(t.Context(), claimProject, owner, in)

	// then
	if err != nil || preview.Project != p.Project || preview.Applied || preview.FileVersions != 1 ||
		len(*seen) != 5 || (*seen)[4].CommandName != "commitTransaction" {
		t.Fatalf("retention preview did not report one eligible revision: %+v (%v)", preview, err)
	}
	aggregate := (*seen)[3].Command
	for _, term := range []string{"$lookup", "$count", "newer", "retired", "version", memoryHeadCollection,
		memoryFilePinCollection, memoryFileConflictCollection, "base_version", "observed_version", "resolved_version"} {
		if !bytes.Contains(aggregate, []byte(term)) {
			t.Fatalf("retention query omitted %s protection", term)
		}
	}
	stages, err := aggregate.Lookup("pipeline").Array().Values()
	if err != nil || len(stages) != 15 {
		t.Fatal("unexpected retention pipeline")
	}
	pins := stages[10].Document().Lookup("$match", "pins.0", "$exists")
	conflicts := stages[12].Document().Lookup("$match", "conflicts.0", "$exists")
	if pins.Type != bson.TypeBoolean || pins.Boolean() || conflicts.Type != bson.TypeBoolean || conflicts.Boolean() ||
		stages[13].Document().Lookup("$limit").AsInt64() != int64(in.Limit) {
		t.Fatal("candidate limit was applied before excluding reference protections")
	}

	t.Run("apply and audit share the preview criteria and transaction", func(t *testing.T) {
		applying := in
		applying.Apply = true
		peer, commands := mockTaskStore(t, append(slices.Clone(replies), ok, ok, ok, ok)...)
		report, err := peer.RetainRuntimeMemoryFiles(t.Context(), claimProject, owner, applying)
		if err != nil || !report.Applied || report.FileVersions != 1 || len(*commands) != 8 ||
			(*commands)[7].CommandName != "commitTransaction" ||
			!bytes.Equal((*commands)[3].Command.Lookup("pipeline").Array(), aggregate.Lookup("pipeline").Array()) {
			t.Fatalf("apply did not share the authoritative candidate set: %+v (%v)", report, err)
		}
		event := handoffReceiptFromInsert[eventDocument](t, (*commands)[6].Command)
		if event.ID.Scope != p || event.Value.Kind != "knowledge_retention_applied" ||
			(*commands)[4].Command.Lookup("txnNumber").AsInt64() != (*commands)[6].Command.Lookup("txnNumber").AsInt64() {
			t.Fatal("delete escaped the project event transaction")
		}
		deletes, err := (*commands)[4].Command.Lookup("deletes").Array().Values()
		if err != nil || len(deletes) != 1 {
			t.Fatal("missing bounded revision delete")
		}
		filter := deletes[0].Document().Lookup("q").Document()
		keys, err := filter.Lookup("_id", "$in").Array().Values()
		if err != nil || len(keys) != 1 {
			t.Fatal("delete did not use the exact eligible coordinate")
		}
		var got memoryRevisionID
		if err := bson.Unmarshal(keys[0].Document(), &got); err != nil || got != id {
			t.Fatalf("delete targets the wrong revision: %+v (%v)", got, err)
		}
	})

	t.Run("current or retirement boundary returned by the database is rejected", func(t *testing.T) {
		for _, bounds := range []struct{ current, retired int }{{2, 0}, {8, 2}} {
			candidate := bson.M{"_id": id, "created_at": claimTime.Add(-48 * time.Hour), "newer": 3,
				"current": bounds.current, "retired": bounds.retired}
			peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(memoryRevisionCollection, candidate), ok)...)
			applying := in
			applying.Apply = true
			report, err := peer.RetainRuntimeMemoryFiles(t.Context(), claimProject, owner, applying)
			if err == nil || report.FileVersions != 0 || len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
				t.Fatal("protected revision reached the delete command")
			}
		}
	})

	t.Run("wrong project or out-of-policy candidates cannot reach a delete", func(t *testing.T) {
		foreign := id
		foreign.Memory.Project.Project = "another-project"
		for _, rows := range [][]any{
			{bson.M{"_id": foreign, "created_at": claimTime.Add(-48 * time.Hour), "newer": 3, "current": 8, "retired": 4}},
			{bson.M{"_id": id, "created_at": claimTime.Add(-24 * time.Hour), "newer": 3, "current": 8, "retired": 4}},
			{bson.M{"_id": id, "created_at": claimTime.Add(-48 * time.Hour), "newer": 2, "current": 8, "retired": 4}},
			{eligible, eligible},
			{eligible, eligible, eligible},
		} {
			peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(memoryRevisionCollection, rows...), ok)...)
			applying := in
			applying.Apply = true
			report, err := peer.RetainRuntimeMemoryFiles(t.Context(), claimProject, owner, applying)
			if err == nil || report.FileVersions != 0 || len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
				t.Fatal("unsafe candidate batch reached a file deletion")
			}
		}
	})

	t.Run("a changed batch never publishes a cleanup event", func(t *testing.T) {
		failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		noMatch := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}}
		applying := in
		applying.Apply = true
		for _, deleteReply := range []bson.D{failure, noMatch} {
			peer, seen := mockTaskStore(t, append(slices.Clone(replies), deleteReply, ok)...)
			report, err := peer.RetainRuntimeMemoryFiles(t.Context(), claimProject, owner, applying)
			if err == nil || report.Applied || report.FileVersions != 0 || len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
				t.Fatal("invalid delete acknowledgment was reported as successful")
			}
		}
		peer, seen := mockTaskStore(t, append(slices.Clone(replies), ok, ok, failure, ok)...)
		report, err := peer.RetainRuntimeMemoryFiles(t.Context(), claimProject, owner, applying)
		if err == nil || report.FileVersions != 0 || (*seen)[7].CommandName != "abortTransaction" {
			t.Fatal("event insert failure did not roll back the deletion")
		}
	})

	t.Run("empty apply never issues a delete", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(memoryRevisionCollection), ok)...)
		applying := in
		applying.Apply = true
		report, err := peer.RetainRuntimeMemoryFiles(t.Context(), claimProject, owner, applying)
		if err != nil || !report.Applied || report.FileVersions != 0 || len(*seen) != 5 || (*seen)[4].CommandName != "commitTransaction" {
			t.Fatalf("empty apply attempted a delete: %+v (%v)", report, err)
		}
	})

	t.Run("pin and unpin are exact and deletion remains authoritative", func(t *testing.T) {
		head := memoryHead{ID: id.Memory, Version: 8, Author: "owner", Updated: claimTime}
		peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(memoryHeadCollection, head),
			findTasksReply(memoryRevisionCollection, bson.M{"_id": id}), ok, ok)...)
		err := peer.PinRuntimeMemoryFile(t.Context(), claimProject, owner, ref, true)
		if err != nil || len(*seen) != 7 || (*seen)[5].Command.Lookup("update").StringValue() != memoryFilePinCollection ||
			(*seen)[6].CommandName != "commitTransaction" {
			t.Fatalf("did not pin the exact visible version: %v", err)
		}
		head.Retired = 2
		peer, seen = mockTaskStore(t, append(ownerReviewFence(), findTasksReply(memoryHeadCollection, head), ok)...)
		err = peer.PinRuntimeMemoryFile(t.Context(), claimProject, owner, ref, true)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("retired revision was pinned")
		}
		peer, seen = mockTaskStore(t, append(ownerReviewFence(), ok, ok)...)
		err = peer.PinRuntimeMemoryFile(t.Context(), claimProject, owner, ref, false)
		if err != nil || len(*seen) != 5 || (*seen)[3].Command.Lookup("delete").StringValue() != memoryFilePinCollection {
			t.Fatalf("could not clear an exact pin after retirement: %v", err)
		}
	})

	t.Run("pins require an existing revision at the exact address", func(t *testing.T) {
		head := memoryHead{ID: id.Memory, Version: 8, Author: "owner", Updated: claimTime}
		moved := id
		moved.Version++
		failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		for _, read := range []bson.D{findTasksReply(memoryRevisionCollection), findTasksReply(memoryRevisionCollection, bson.M{"_id": moved}), failure} {
			peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(memoryHeadCollection, head), read, ok)...)
			err := peer.PinRuntimeMemoryFile(t.Context(), claimProject, owner, ref, true)
			if err == nil || len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
				t.Fatal("missing or invalid revision reached the pin collection")
			}
		}
	})

	t.Run("Agent cannot preview or pin", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(claimFenceReplies()[:3:3], ok)...)
		_, err := peer.RetainRuntimeMemoryFiles(t.Context(), claimProject, "fixture-worker", in)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("Agent reached candidate selection")
		}
		peer, _ = mockTaskStore(t, append(claimFenceReplies()[:3:3], ok)...)
		err = peer.PinRuntimeMemoryFile(t.Context(), claimProject, "fixture-worker", ref, true)
		assertClaimFault(t, err, "FORBIDDEN")
	})
}

func TestMongoMemoryFileRetentionRejectsInvalidPoliciesBeforeAccess(t *testing.T) {
	store := &Store{}
	err := store.PinRuntimeMemoryFile(t.Context(), claimProject, "fixture-owner",
		storage.MemoryFileRef{Project: claimProject.Project, Machine: "desk", LogicalPath: "memory/notes.md"}, true)
	assertClaimFault(t, err, "VALIDATION")
	for _, in := range []storage.MemoryFileRetentionInput{
		{Project: claimProject.Project, FileMaxAgeHours: 24, Limit: 1},
		{Project: claimProject.Project, FileKeepVersions: 1, FileMaxAgeHours: maxFileRetentionAgeHours + 1, Limit: 1},
		{Project: claimProject.Project, FileKeepVersions: 1, FileMaxAgeHours: 24, Limit: maxFileRetentionBatch + 1},
	} {
		_, err := store.RetainRuntimeMemoryFiles(t.Context(), claimProject, "fixture-owner", in)
		assertClaimFault(t, err, "VALIDATION")
	}
}
