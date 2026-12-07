// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"maps"
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoPlanConflictReopensWithoutExposingContent(t *testing.T) {
	// given
	const owner, change = "fixture-owner", "feature"
	keyring := graphFixtureKeyring(t)
	project := keyForProject(claimProject)
	tag, err := keyring.VerificationTag(keyring.ActiveID(), planContentNamespace(project)+"\x00"+project.Project)
	if err != nil {
		t.Fatal(err)
	}
	in := storage.PlanImportConflict{ID: "import_conflict_test", Phase: "apply", SourceID: "import_unchanged",
		Code: "VERSION_CONFLICT", Message: "The inspected plan has changed."}
	ok := mongoWriteAccepted()
	ownerWrite := append(ownerReviewFence(), findTasksReply(planContentKeyCollection), reflectMongoValue(bson.M{"tag": tag}))
	store, seen := mockTaskStore(t, append(slices.Clone(ownerWrite), ok, ok)...)
	store.contentKeys = keyring

	// when
	if err := store.RecordRuntimePlanConflict(t.Context(), claimProject, owner, change, in); err != nil {
		t.Fatal(err)
	}

	// then
	if len(*seen) != 7 || (*seen)[6].CommandName != "commitTransaction" {
		t.Fatal("conflict record was not committed")
	}
	command := (*seen)[5].Command
	update := mongoUpdateFields(t, command)
	writes, err := command.Lookup("updates").Array().Values()
	if err != nil || len(writes) != 1 {
		t.Fatal("expected one conflict observation")
	}
	coordinates := writes[0].Document().Lookup("q").Document()
	if bytes.Contains(command, []byte(in.Message)) || coordinates.Lookup("phase").StringValue() != in.Phase ||
		coordinates.Lookup("code").StringValue() != in.Code || !update.Lookup("$set", "last_seen").Time().Equal(claimTime) ||
		update.Lookup("$unset", "reviewed_at").Type == 0 || update.Lookup("$unset", "reviewed_by").Type == 0 {
		t.Fatal("conflict reporting failed to protect the message and reopen a previously reviewed conflict")
	}
	_, sealed := update.Lookup("$set", "content").Binary()
	scope := planResourceID{Plan: planID{Scope: project, Change: change}, Reference: in.ID}
	row := bson.M{"_id": scope, "phase": in.Phase, "source_id": in.SourceID, "code": in.Code,
		"last_seen": claimTime, "content": sealed}

	reader, reads := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(planConflictCollection, row),
		findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), ok)...)
	reader.contentKeys = keyring
	items, err := reader.ListRuntimePlanConflicts(t.Context(), claimProject, owner, change)
	in.LastSeen = claimTime
	if err != nil || len(items) != 1 || items[0] != in {
		t.Fatalf("authorized Owner could not read the original conflict: %+v (%v)", items, err)
	}
	query := (*reads)[3].Command
	filter := query.Lookup("filter").Document()
	if filter.Lookup("_id.tenant").StringValue() != claimProject.Tenant || filter.Lookup("_id.project").StringValue() != claimProject.Project ||
		filter.Lookup("_id.change").StringValue() != change || filter.Lookup("reviewed_at").Type != bson.TypeNull ||
		query.Lookup("limit").AsInt64() != 100 || query.Lookup("sort", "last_seen").AsInt64() != -1 {
		t.Fatal("conflict queue must be bounded, scoped, and exclude reviewed items")
	}

	reviewer, reviewed := mockTaskStore(t, append(ownerReviewFence(), ok, ok)...)
	if err := reviewer.ReviewRuntimePlanConflict(t.Context(), claimProject, owner, storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Change: change}, ID: in.ID}); err != nil {
		t.Fatal(err)
	}
	writes, err = (*reviewed)[3].Command.Lookup("updates").Array().Values()
	if err != nil || len(writes) != 1 {
		t.Fatal("expected one scoped review")
	}
	patch, err := writes[0].Document().Lookup("u").Array().Values()
	if err != nil || len(patch) != 1 || patch[0].Document().Lookup("$set", "reviewed_at", "$ifNull").Type != bson.TypeArray ||
		patch[0].Document().Lookup("$set", "reviewed_by", "$ifNull").Type != bson.TypeArray || (*reviewed)[4].CommandName != "commitTransaction" {
		t.Fatal("repeat review must preserve the first Owner and review time")
	}

	t.Run("Agent access cannot reach the queue", func(t *testing.T) {
		peer, commands := mockTaskStore(t, append(claimFenceReplies()[:3:3], ok)...)
		items, err := peer.ListRuntimePlanConflicts(t.Context(), claimProject, "fixture-worker", change)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(items) != 0 || len(*commands) != 4 || (*commands)[3].CommandName != "abortTransaction" {
			t.Fatal("non-Owner credential reached the conflict query")
		}
	})

	t.Run("Agent access cannot review an item", func(t *testing.T) {
		peer, commands := mockTaskStore(t, append(claimFenceReplies()[:3:3], ok)...)
		err := peer.ReviewRuntimePlanConflict(t.Context(), claimProject, "fixture-worker", storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Change: change}, ID: in.ID})
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*commands) != 4 || (*commands)[3].CommandName != "abortTransaction" {
			t.Fatal("non-Owner credential executed a review update")
		}
	})

	t.Run("query failure aborts without a partial queue", func(t *testing.T) {
		failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		peer, commands := mockTaskStore(t, append(ownerReviewFence(), failure, ok)...)
		items, err := peer.ListRuntimePlanConflicts(t.Context(), claimProject, owner, change)
		if err == nil || len(items) != 0 || len(*commands) != 5 || (*commands)[4].CommandName != "abortTransaction" {
			t.Fatal("query failure did not abort the Owner transaction")
		}
	})

	t.Run("a foreign record cannot be decrypted or returned", func(t *testing.T) {
		foreign := scope
		foreign.Plan.Scope.Project = "other-project"
		foreignRow := bson.M{"_id": foreign, "phase": in.Phase, "source_id": in.SourceID, "code": in.Code,
			"last_seen": claimTime, "content": sealed}
		peer, commands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(planConflictCollection, foreignRow), ok)...)
		peer.contentKeys = keyring
		items, err := peer.ListRuntimePlanConflicts(t.Context(), claimProject, owner, change)
		if err == nil || len(items) != 0 || len(*commands) != 5 || (*commands)[4].CommandName != "abortTransaction" {
			t.Fatal("foreign record did not abort before decryption")
		}
	})

	binding := conflictContentBinding(in.Phase, in.SourceID, in.Code)
	emptyContent, err := store.sealPlanBytes(scope, planConflictContent, binding, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name     string
		edit     func(bson.M)
		keyless  bool
		checkTag bool
		keyRows  []any
	}{
		{name: "missing keyring", keyless: true},
		{name: "malformed envelope", edit: func(row bson.M) { row["content"] = []byte("invalid ciphertext") }},
		{name: "unregistered key", checkTag: true},
		{name: "mismatched key tag", checkTag: true, keyRows: []any{bson.M{"tag": []byte("invalid tag")}}},
		{name: "tampered diagnostic phase", edit: func(row bson.M) { row["phase"] = "preview" }, checkTag: true, keyRows: []any{bson.M{"tag": tag}}},
		{name: "empty authenticated diagnostic", edit: func(row bson.M) { row["content"] = emptyContent }, checkTag: true, keyRows: []any{bson.M{"tag": tag}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			saved := maps.Clone(row)
			if tt.edit != nil {
				tt.edit(saved)
			}
			replies := append(ownerReviewFence(), findTasksReply(planConflictCollection, saved))
			if tt.checkTag {
				replies = append(replies, findTasksReply(planContentKeyCollection, tt.keyRows...))
			}
			peer, commands := mockTaskStore(t, append(replies, ok)...)
			if !tt.keyless {
				peer.contentKeys = keyring
			}
			items, err := peer.ListRuntimePlanConflicts(t.Context(), claimProject, owner, change)
			if err == nil || len(items) != 0 || len(*commands) != len(replies)+1 || (*commands)[len(replies)].CommandName != "abortTransaction" {
				t.Fatal("unreadable conflict did not abort the listing")
			}
		})
	}

	t.Run("missing review is scoped to the requested project and change", func(t *testing.T) {
		peer, commands := mockTaskStore(t, append(ownerReviewFence(), bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}}, ok)...)
		err := peer.ReviewRuntimePlanConflict(t.Context(), claimProject, owner, storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Change: change}, ID: in.ID})
		assertClaimFault(t, err, "NOT_FOUND")
		writes, err := (*commands)[3].Command.Lookup("updates").Array().Values()
		if err != nil || len(writes) != 1 || len(*commands) != 5 {
			t.Fatal("expected a single scoped review attempt")
		}
		key := writes[0].Document().Lookup("q", "_id").Document()
		if key.Lookup("tenant").StringValue() != claimProject.Tenant || key.Lookup("project").StringValue() != claimProject.Project ||
			key.Lookup("change").StringValue() != change || key.Lookup("reference").StringValue() != in.ID {
			t.Fatal("review command did not match the requested coordinates")
		}
	})
}

func TestMongoPlanConflictValidationRejectsUnstorableInputs(t *testing.T) {
	// given
	store := &Store{}
	valid := storage.PlanImportConflict{ID: "conflict", Phase: "preview", Code: "CONFLICT", Message: "Review the plan."}
	for _, tt := range []struct {
		name string
		edit func(*storage.PlanImportConflict)
	}{
		{name: "empty identifier", edit: func(in *storage.PlanImportConflict) { in.ID = "" }},
		{name: "invalid phase", edit: func(in *storage.PlanImportConflict) { in.Phase = "unknown" }},
		{name: "private error code", edit: func(in *storage.PlanImportConflict) { in.Code = "INTERNAL" }},
		{name: "empty message", edit: func(in *storage.PlanImportConflict) { in.Message = "" }},
		{name: "oversize message", edit: func(in *storage.PlanImportConflict) { in.Message = string(bytes.Repeat([]byte("x"), 4097)) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// when
			in := valid
			tt.edit(&in)
			err := store.RecordRuntimePlanConflict(t.Context(), claimProject, "fixture-owner", "feature", in)

			// then
			assertClaimFault(t, err, "VALIDATION")
		})
	}
	_, err := store.ListRuntimePlanConflicts(t.Context(), claimProject, "fixture-owner", "")
	assertClaimFault(t, err, "VALIDATION")
	err = store.ReviewRuntimePlanConflict(t.Context(), claimProject, "fixture-owner", storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Change: "feature"}, ID: ""})
	assertClaimFault(t, err, "VALIDATION")
}
