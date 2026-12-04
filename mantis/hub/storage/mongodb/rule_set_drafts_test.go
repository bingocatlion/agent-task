// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"math"
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func ruleDraftFixture() (ruleSetDocument, storage.RuleFileInput, ruleFileDocument) {
	set := ruleSetDocument{ID: ruleSetID{Tenant: claimProject.Tenant, Slug: "review-guide"}, Name: "Review guide",
		Global: true, Author: "owner", CreatedAt: claimTime, DraftClock: claimTime, Defaults: `{"mode":"strict","retry":3}`}
	seen := 1
	in := storage.RuleFileInput{RuleSet: set.ID.Slug, LogicalPath: "rules/review.md", Target: "codex", MergeMode: "append",
		Body: "Evidence is required.", ExpectedVersion: &seen, AppliesToLabels: []string{"review"}}
	file := ruleFileDocument{ID: ruleFileVersionID{File: ruleFileID{Set: set.ID, Path: in.LogicalPath, Target: in.Target, Selector: `["review"]`}, Version: seen},
		Value: storage.RuleFileVersion{RuleSet: in.RuleSet, LogicalPath: in.LogicalPath, Target: in.Target, MergeMode: in.MergeMode,
			Body: "Prior draft", Version: seen, Author: set.Author, CreatedAt: claimTime, AppliesToLabels: in.AppliesToLabels}}
	return set, in, file
}

func TestMongoRuleDraftCreatesSetAtPrimaryClockAndRejectsDuplicate(t *testing.T) {
	set, _, _ := ruleDraftFixture()
	in := storage.RuleSetInput{Slug: set.ID.Slug, Name: set.Name, Global: set.Global,
		DefaultVars: map[string]any{"mode": "strict", "retry": 3}}
	authority := ownerReviewFence()[:2:2]
	ok := mongoWriteAccepted()
	t.Run("new set", func(t *testing.T) {
		store, seen := mockTaskStore(t, append(authority, reflectMongoValue(set), ok)...)
		got, err := store.CreateRuntimeRuleSet(t.Context(), set.ID.Tenant, "fixture-owner", in, set.Defaults)
		if err != nil || got.Slug != set.ID.Slug || got.LatestRelease != 0 || !got.CreatedAt.Equal(claimTime) ||
			got.Author != set.Author || got.DefaultVars["mode"] != "strict" || len(*seen) != 4 {
			t.Fatalf("new draft catalog was not committed: %+v (%v)", got, err)
		}
		create := (*seen)[2].Command
		if create.Lookup("findAndModify").StringValue() != ruleSetCollection || !create.Lookup("upsert").Boolean() ||
			create.Lookup("query", "_id", "tenant").StringValue() != set.ID.Tenant ||
			create.Lookup("update", "$setOnInsert", "defaults").StringValue() != set.Defaults ||
			!create.Lookup("update", "$currentDate", "created_at").Boolean() ||
			(*seen)[3].CommandName != "commitTransaction" {
			t.Fatal("new catalog used wrong identity, defaults or clock")
		}
	})
	t.Run("existing set is untouched", func(t *testing.T) {
		duplicate := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 11000}}
		store, seen := mockTaskStore(t, append(authority, duplicate, ok)...)
		_, err := store.CreateRuntimeRuleSet(t.Context(), set.ID.Tenant, "fixture-owner", in, set.Defaults)
		assertClaimFault(t, err, "CONFLICT")
		if len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("duplicate set allocated a new draft")
		}
	})
	t.Run("malformed defaults are rejected before opening a transaction", func(t *testing.T) {
		store, seen := mockTaskStore(t)
		_, err := store.CreateRuntimeRuleSet(t.Context(), set.ID.Tenant, "fixture-owner", in, `[]`)
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 0 {
			t.Fatal("invalid defaults reached the database")
		}
	})
	t.Run("invalid server coordinates cause rollback", func(t *testing.T) {
		foreign := set
		foreign.ID.Tenant = "foreign"
		store, seen := mockTaskStore(t, append(authority, reflectMongoValue(foreign), ok)...)
		got, err := store.CreateRuntimeRuleSet(t.Context(), set.ID.Tenant, "fixture-owner", in, set.Defaults)
		if err == nil || got.Slug != "" || len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatalf("invalid set response was accepted: %+v (%v)", got, err)
		}
	})
}

func TestMongoRuleDraftWritesImmutableVersionAndRejectsStaleEditors(t *testing.T) {
	set, in, prior := ruleDraftFixture()
	selector := prior.ID.File.Selector
	ok := mongoWriteAccepted()
	authority := append(ownerReviewFence()[:2:2], reflectMongoValue(set),
		findTasksReply(ruleFileCollection, prior))
	t.Run("new version", func(t *testing.T) {
		store, seen := mockTaskStore(t, append(authority[:len(authority):len(authority)], ok, ok)...)
		got, err := store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, "fixture-owner", in, selector, false)
		if err != nil || got.Version != prior.ID.Version+1 || got.Body != in.Body || !got.CreatedAt.Equal(claimTime) ||
			len(*seen) != 6 || (*seen)[5].CommandName != "commitTransaction" {
			t.Fatalf("draft revision did not commit: %+v (%v)", got, err)
		}
		fence, lookup, insert := (*seen)[2].Command, (*seen)[3].Command, (*seen)[4].Command
		if !fence.Lookup("update", "$currentDate", "draft_clock").Boolean() ||
			lookup.Lookup("filter", "_id.selector").StringValue() != selector ||
			lookup.Lookup("sort", "_id.version").AsInt64() != -1 ||
			insert.Lookup("txnNumber").AsInt64() != fence.Lookup("txnNumber").AsInt64() {
			t.Fatal("draft revision did not share its set fence and exact selector")
		}
		doc := handoffReceiptFromInsert[ruleFileDocument](t, insert)
		if doc.ID.File != prior.ID.File || doc.ID.Version != got.Version || doc.Value.Author != "owner" || doc.Value.Body != in.Body {
			t.Fatal("wrong immutable revision was inserted")
		}
	})
	t.Run("stale editor cannot overwrite", func(t *testing.T) {
		stale := 0
		input := in
		input.ExpectedVersion = &stale
		store, seen := mockTaskStore(t, append(authority[:len(authority):len(authority)], ok)...)
		_, err := store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, "fixture-owner", input, selector, false)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("stale editor submitted a file write")
		}
	})
}

func TestMongoRuleDraftFirstVersionAndWriteFailure(t *testing.T) {
	set, in, prior := ruleDraftFixture()
	first := 0
	in.ExpectedVersion = &first
	selector := prior.ID.File.Selector
	owner := ownerReviewFence()[:2:2]
	fence := append(owner, reflectMongoValue(set))
	lookup := append(slices.Clone(fence), findTasksReply(ruleFileCollection))
	ok := mongoWriteAccepted()
	const token = "fixture-owner"
	t.Run("first file revision is one", func(t *testing.T) {
		store, seen := mockTaskStore(t, append(slices.Clone(lookup), ok, ok)...)
		out, err := store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, token, in, selector, true)
		if err != nil || out.Version != 1 || !out.Template || len(*seen) != 6 || (*seen)[5].CommandName != "commitTransaction" {
			t.Fatalf("initial revision was not committed: %+v (%v)", out, err)
		}
	})
	t.Run("failed file insert aborts", func(t *testing.T) {
		fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		store, seen := mockTaskStore(t, append(slices.Clone(lookup), fail, ok)...)
		out, err := store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, token, in, selector, false)
		if err == nil || out.Version != 0 || len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatalf("file insert failure left a reported revision: %+v (%v)", out, err)
		}
	})
	t.Run("missing set stops the write", func(t *testing.T) {
		store, seen := mockTaskStore(t, append(owner, reflectMongoValue(nil), ok)...)
		_, err := store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, token, in, selector, false)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("missing rule set reached the file revision lookup")
		}
	})
	t.Run("selector must match normalized labels", func(t *testing.T) {
		store, seen := mockTaskStore(t)
		_, err := store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, token, in, `["foreign"]`, false)
		assertClaimFault(t, err, "VALIDATION")
		input := in
		input.AppliesToLabels = []string{"review", "review"}
		_, err = store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, token, input, selector, false)
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 0 {
			t.Fatal("invalid selector reached the database")
		}
	})
	t.Run("foreign revision cannot drive a write", func(t *testing.T) {
		foreign := prior
		foreign.ID.File.Set.Tenant = "foreign"
		store, seen := mockTaskStore(t, append(slices.Clone(fence), findTasksReply(ruleFileCollection, foreign), ok)...)
		out, err := store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, token, in, selector, false)
		if err == nil || out.Version != 0 || len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("foreign revision was used in version calculation")
		}
	})
	t.Run("exhausted version does not wrap", func(t *testing.T) {
		input := in
		limit := math.MaxInt
		input.ExpectedVersion = &limit
		exhausted := prior
		exhausted.ID.Version = limit
		store, seen := mockTaskStore(t, append(slices.Clone(fence), findTasksReply(ruleFileCollection, exhausted), ok)...)
		out, err := store.WriteRuntimeRuleFile(t.Context(), set.ID.Tenant, token, input, selector, false)
		if err == nil || out.Version != 0 || len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("exhausted revision counter wrapped")
		}
	})
}

func TestMongoRuleDraftReadsLatestFilesAndDigestAtOneSnapshot(t *testing.T) {
	set, _, first := ruleDraftFixture()
	second := first
	second.ID.File.Path, second.Value.LogicalPath = "rules/safety.md", "rules/safety.md"
	second.ID.File.Selector, second.Value.AppliesToLabels = "[]", nil
	want, err := storage.RuleDraftDigest([]storage.RuleFileVersion{first.Value, second.Value})
	if err != nil {
		t.Fatal(err)
	}
	ok := mongoWriteAccepted()
	replies := append(ownerReviewFence()[:2:2], findTasksReply(ruleSetCollection, set), findTasksReply(ruleFileCollection, first, second), ok)
	store, seen := mockTaskStore(t, replies...)

	got, err := store.ReadRuntimeRuleDraft(t.Context(), set.ID.Tenant, "fixture-owner", set.ID.Slug)

	if err != nil || !got.Draft || got.RuleSet != set.ID.Slug || got.DefaultVars["retry"] != float64(3) ||
		got.DraftDigest != want || len(got.Files) != 2 || got.Files[0].LogicalPath != first.ID.File.Path ||
		len(*seen) != 5 || (*seen)[4].CommandName != "commitTransaction" {
		t.Fatalf("wrong canonical draft snapshot: %+v (%v)", got, err)
	}
	aggregate := (*seen)[3].Command
	stages, err := aggregate.Lookup("pipeline").Array().Values()
	if err != nil || len(stages) != 5 || stages[0].Document().Lookup("$match", "_id.tenant").StringValue() != set.ID.Tenant ||
		stages[1].Document().Lookup("$sort", "_id.version").AsInt64() != -1 ||
		stages[2].Document().Lookup("$group", "file", "$first").StringValue() != "$$ROOT" ||
		stages[4].Document().Lookup("$sort", "_id.selector").AsInt64() != 1 ||
		aggregate.Lookup("txnNumber").AsInt64() != (*seen)[2].Command.Lookup("txnNumber").AsInt64() {
		t.Fatal("latest draft projection was not scoped and sorted in the authorization snapshot")
	}
}

func TestMongoRuleDraftReadRejectsInvalidScopeAndPayloads(t *testing.T) {
	set, _, first := ruleDraftFixture()
	owner := ownerReviewFence()[:2:2]
	base := append(owner, findTasksReply(ruleSetCollection, set))
	ok := mongoWriteAccepted()
	t.Run("worker cannot read an Owner draft", func(t *testing.T) {
		worker := append(claimFenceReplies()[:2:2], ok)
		store, seen := mockTaskStore(t, worker...)
		_, err := store.ReadRuntimeRuleDraft(t.Context(), set.ID.Tenant, "fixture-worker", set.ID.Slug)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != len(worker) || (*seen)[2].CommandName != "abortTransaction" {
			t.Fatal("unauthorized draft reader reached the rule catalog")
		}
	})
	t.Run("empty set has canonical empty digest", func(t *testing.T) {
		store, seen := mockTaskStore(t, append(slices.Clone(base), findTasksReply(ruleFileCollection), ok)...)
		out, err := store.ReadRuntimeRuleDraft(t.Context(), set.ID.Tenant, "fixture-owner", set.ID.Slug)
		want, digestErr := storage.RuleDraftDigest([]storage.RuleFileVersion{})
		if err != nil || digestErr != nil || out.DraftDigest != want || out.Files == nil || len(out.Files) != 0 ||
			len(*seen) != 5 || (*seen)[4].CommandName != "commitTransaction" {
			t.Fatalf("empty draft digest or snapshot was invalid: %+v (%v)", out, err)
		}
	})
	t.Run("missing set yields not found", func(t *testing.T) {
		store, seen := mockTaskStore(t, append(owner, findTasksReply(ruleSetCollection), ok)...)
		_, err := store.ReadRuntimeRuleDraft(t.Context(), set.ID.Tenant, "fixture-owner", set.ID.Slug)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("read tried to assemble files for a missing set")
		}
	})
	foreign := first
	foreign.ID.File.Set.Tenant = "foreign"
	corrupt := first
	corrupt.Value.Version++
	malformed := set
	malformed.Defaults = "null"
	fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
	for _, tc := range []struct {
		name    string
		replies []bson.D
	}{
		{"foreign tenant revision", append(slices.Clone(base), findTasksReply(ruleFileCollection, first, foreign), ok)},
		{"duplicate draft coordinate", append(slices.Clone(base), findTasksReply(ruleFileCollection, first, first), ok)},
		{"mismatched revision payload", append(slices.Clone(base), findTasksReply(ruleFileCollection, corrupt), ok)},
		{"invalid persisted defaults", append(owner, findTasksReply(ruleSetCollection, malformed), ok)},
		{"unavailable draft listing", append(slices.Clone(base), fail, ok)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, seen := mockTaskStore(t, tc.replies...)
			out, err := store.ReadRuntimeRuleDraft(t.Context(), set.ID.Tenant, "fixture-owner", set.ID.Slug)
			if err == nil || out.Files != nil || out.DraftDigest != "" || len(*seen) != len(tc.replies) ||
				(*seen)[len(*seen)-1].CommandName != "abortTransaction" {
				t.Fatalf("read returned invalid or partial data: %+v (%v)", out, err)
			}
		})
	}
}
