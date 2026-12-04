// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoLegacyRulePublishesImmutableVersionWithPrimaryClock(t *testing.T) {
	input := storage.RuleInput{Slug: "release-review", Body: "Require evidence before approval."}
	id := legacyRuleID{Tenant: claimProject.Tenant, Slug: input.Slug}
	head := legacyRuleHead{ID: id, Version: 2, Created: claimTime}
	ok := mongoWriteAccepted()
	replies := append(ownerReviewFence()[:2:2], reflectMongoValue(head), ok, ok)
	store, seen := mockTaskStore(t, replies...)

	rule, err := store.PublishRuntimeLegacyRule(t.Context(), id.Tenant, "fixture-owner", input)

	if err != nil || rule.RuleInput != input || rule.Version != 2 || rule.Author != "owner" || !rule.Created.Equal(claimTime) ||
		len(*seen) != len(replies) || (*seen)[4].CommandName != "commitTransaction" {
		t.Fatalf("rule version was not committed: %+v (%v)", rule, err)
	}
	advance, insert := (*seen)[2].Command, (*seen)[3].Command
	if advance.Lookup("findAndModify").StringValue() != legacyRuleHeadCollection || !advance.Lookup("upsert").Boolean() ||
		advance.Lookup("query", "_id", "tenant").StringValue() != id.Tenant {
		t.Fatal("version allocator was not scoped to the tenant and rule")
	}
	pipeline, err := advance.Lookup("update").Array().Values()
	if err != nil || len(pipeline) != 1 || pipeline[0].Document().Lookup("$set", "created_at").StringValue() != "$$NOW" ||
		pipeline[0].Document().Lookup("$set", "version", "$add").Type == 0 {
		t.Fatal("version allocation must use the next revision and the MongoDB primary clock")
	}
	saved := handoffReceiptFromInsert[legacyRuleDocument](t, insert)
	if saved.ID != (legacyRuleVersionID{Rule: id, Version: rule.Version}) || saved.Author != rule.Author || saved.Body != rule.Body ||
		insert.Lookup("txnNumber").AsInt64() != advance.Lookup("txnNumber").AsInt64() {
		t.Fatalf("the immutable revision did not share its version allocation transaction: %+v", saved)
	}
}

func TestMongoLegacyRulePublishRollsBackAndRefencesOwnerAfterConflict(t *testing.T) {
	input := storage.RuleInput{Slug: "release-review", Body: "Require evidence before approval."}
	tenant := claimProject.Tenant
	head := legacyRuleHead{ID: legacyRuleID{Tenant: tenant, Slug: input.Slug}, Version: 1, Created: claimTime}
	ok := mongoWriteAccepted()
	authority := ownerReviewFence()[:2:2]
	t.Run("insert error aborts the version counter", func(t *testing.T) {
		failed := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}, {Key: "errmsg", Value: "fixture insert error"}}
		store, seen := mockTaskStore(t, append(slices.Clone(authority), reflectMongoValue(head), failed, ok)...)
		rule, err := store.PublishRuntimeLegacyRule(t.Context(), tenant, "fixture-owner", input)
		if err == nil || rule != (storage.Rule{}) || len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatalf("failed version insert left an apparent commit: %+v (%v)", rule, err)
		}
	})
	t.Run("retried allocation reads the current Owner and version", func(t *testing.T) {
		conflict := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 112},
			{Key: "errorLabels", Value: bson.A{"TransientTransactionError"}}}
		replies := append(slices.Clone(authority), conflict, ok)
		replies = append(replies, authority...)
		next := head
		next.Version = 2
		store, seen := mockTaskStore(t, append(replies, reflectMongoValue(next), ok, ok)...)
		rule, err := store.PublishRuntimeLegacyRule(t.Context(), tenant, "fixture-owner", input)
		if err != nil || rule.Version != 2 || len(*seen) != 9 ||
			(*seen)[3].CommandName != "abortTransaction" || (*seen)[8].CommandName != "commitTransaction" ||
			(*seen)[4].Command.Lookup("findAndModify").StringValue() != credentialCollection ||
			(*seen)[5].Command.Lookup("findAndModify").StringValue() != agentCollection ||
			(*seen)[4].Command.Lookup("txnNumber").AsInt64() <= (*seen)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("version allocation did not retry from fresh authority: %+v (%v), commands %d", rule, err, len(*seen))
		}
	})
	t.Run("malformed counter result is never materialized", func(t *testing.T) {
		invalid := head
		invalid.ID.Tenant = "unexpected-tenant"
		store, seen := mockTaskStore(t, append(slices.Clone(authority), reflectMongoValue(invalid), ok)...)
		rule, err := store.PublishRuntimeLegacyRule(t.Context(), tenant, "fixture-owner", input)
		if err == nil || rule != (storage.Rule{}) || len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("invalid version counter reached revision insert")
		}
	})
	t.Run("worker and invalid input cannot allocate versions", func(t *testing.T) {
		store, seen := mockTaskStore(t, append(claimFenceReplies()[:2:2], ok)...)
		_, err := store.PublishRuntimeLegacyRule(t.Context(), tenant, "fixture-owner", storage.RuleInput{Slug: input.Slug, Body: strings.Repeat("x", 65537)})
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 0 {
			t.Fatal("oversized rule reached the database")
		}
		_, err = store.PublishRuntimeLegacyRule(t.Context(), tenant, "fixture-worker", input)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != 3 || (*seen)[2].CommandName != "abortTransaction" {
			t.Fatal("non-Owner was allowed to allocate a tenant rule")
		}
	})
}

func TestMongoLegacyRuleBindingValidatesPinnedRevisionAndProjectAuthority(t *testing.T) {
	const owner = "fixture-owner"
	version := 3
	in := storage.RuleBinding{Project: claimProject.Project, Slug: "deployment", Version: &version, Priority: 4}
	id := legacyRuleID{Tenant: claimProject.Tenant, Slug: in.Slug}
	revision := legacyRuleDocument{ID: legacyRuleVersionID{Rule: id, Version: version}}
	ok := mongoWriteAccepted()
	t.Run("bind the exact revision", func(t *testing.T) {
		replies := append(ownerReviewFence(), findTasksReply(legacyRuleVersionCollection, revision), ok, ok)
		store, seen := mockTaskStore(t, replies...)
		out, err := store.BindRuntimeLegacyRule(t.Context(), claimProject, owner, in)
		if err != nil || out.Version == nil || *out.Version != version || len(*seen) != len(replies) {
			t.Fatalf("pinned rule was not bound: %+v (%v)", out, err)
		}
		filter := (*seen)[3].Command.Lookup("filter").Document()
		if filter.Lookup("_id.tenant").StringValue() != id.Tenant || filter.Lookup("_id.slug").StringValue() != id.Slug ||
			filter.Lookup("_id.version").AsInt64() != int64(version) {
			t.Fatal("binding did not resolve the exact tenant rule version")
		}
		updates, _ := (*seen)[4].Command.Lookup("updates").Array().Values()
		update := updates[0].Document()
		if !update.Lookup("upsert").Boolean() || update.Lookup("u", "version").AsInt64() != int64(version) ||
			update.Lookup("q", "_id", "project").StringValue() != claimProject.Project ||
			(*seen)[5].CommandName != "commitTransaction" {
			t.Fatal("binding write did not use the complete project key")
		}
	})
	t.Run("missing pinned revision does not write", func(t *testing.T) {
		replies := append(ownerReviewFence(), findTasksReply(legacyRuleVersionCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.BindRuntimeLegacyRule(t.Context(), claimProject, owner, in)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != len(replies) || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("missing rule version reached binding write")
		}
	})
	t.Run("unpin switches to latest", func(t *testing.T) {
		latest := in
		latest.Version = nil
		replies := append(ownerReviewFence(), findTasksReply(legacyRuleVersionCollection, revision), ok, ok)
		store, seen := mockTaskStore(t, replies...)
		out, err := store.BindRuntimeLegacyRule(t.Context(), claimProject, owner, latest)
		if err != nil || out.Version != nil || len(*seen) != len(replies) {
			t.Fatalf("could not switch to a floating binding: %+v (%v)", out, err)
		}
		updates, _ := (*seen)[4].Command.Lookup("updates").Array().Values()
		if updates[0].Document().Lookup("u", "version").Type != 0 ||
			(*seen)[3].Command.Lookup("sort", "_id.version").AsInt64() != -1 {
			t.Fatal("switching to latest did not remove the pinned version")
		}
	})
	t.Run("no project crossover or Agent binding", func(t *testing.T) {
		store, seen := mockTaskStore(t, append(claimFenceReplies()[:3:3], ok)...)
		foreign := in
		foreign.Project = "foreign-project"
		_, err := store.BindRuntimeLegacyRule(t.Context(), claimProject, owner, foreign)
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 0 {
			t.Fatal("mismatched binding input reached the database")
		}
		_, err = store.BindRuntimeLegacyRule(t.Context(), claimProject, "fixture-worker", in)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("non-Owner was allowed to modify project rules")
		}
	})
}

func TestMongoLegacyRuleResolutionUsesOneAuthorizedSnapshot(t *testing.T) {
	p := keyForProject(claimProject)
	version := 1
	pinned := legacyRuleBinding{ID: legacyRuleBindingID{Scope: p, Slug: "zebra"}, Version: &version, Priority: -1}
	floating := legacyRuleBinding{ID: legacyRuleBindingID{Scope: p, Slug: "alpha"}, Priority: 2}
	pinnedRule := legacyRuleDocument{ID: legacyRuleVersionID{Rule: legacyRuleID{Tenant: p.Tenant, Slug: pinned.ID.Slug}, Version: version},
		Author: "owner", Created: claimTime, Body: "Original approved rule"}
	latestRule := legacyRuleDocument{ID: legacyRuleVersionID{Rule: legacyRuleID{Tenant: p.Tenant, Slug: floating.ID.Slug}, Version: 4},
		Author: "owner", Created: claimTime, Body: "Latest approved rule"}
	authority := append(claimFenceReplies()[:2:2], reflectMongoValue(bson.M{"scope": "read"}),
		findTasksReply(projectCollection, projectState{ID: p}))
	replies := append(slices.Clone(authority),
		findTasksReply(legacyRuleBindingCollection, pinned, floating), findTasksReply(legacyRuleVersionCollection, pinnedRule),
		findTasksReply(legacyRuleVersionCollection, latestRule), mongoWriteAccepted())

	t.Run("effective bodies follow binding order", func(t *testing.T) {
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeLegacyRules(t.Context(), claimProject, "fixture-worker")
		if err != nil || len(got) != 2 || got[0].Body != pinnedRule.Body || got[0].Version != version ||
			got[1].Body != latestRule.Body || got[1].Version != latestRule.ID.Version || len(*seen) != len(replies) {
			t.Fatalf("wrong rules in the authorized snapshot: %+v (%v)", got, err)
		}
		list := (*seen)[4].Command
		sort := list.Lookup("sort").Document()
		fields, err := sort.Elements()
		if err != nil || len(fields) != 2 || fields[0].Key() != "priority" || fields[1].Key() != "_id.slug" ||
			list.Lookup("filter", "_id.project").StringValue() != p.Project ||
			(*seen)[7].CommandName != "commitTransaction" {
			t.Fatal("effective rules used the wrong project, order or transaction")
		}
		txn := list.Lookup("txnNumber").AsInt64()
		for _, command := range (*seen)[5:8] {
			if command.Command.Lookup("txnNumber").AsInt64() != txn {
				t.Fatal("rule versions were resolved outside the authorized snapshot")
			}
		}
	})
	t.Run("version hints read no bodies", func(t *testing.T) {
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeLegacyRuleReferences(t.Context(), claimProject, "fixture-worker")
		if err != nil || len(got) != 2 || got[0] != (storage.RuleVersionReference{Slug: "zebra", Version: 1}) ||
			got[1] != (storage.RuleVersionReference{Slug: "alpha", Version: 4}) || len(*seen) != len(replies) {
			t.Fatalf("version hints diverged from effective rule selection: %+v (%v)", got, err)
		}
		for _, command := range (*seen)[5:7] {
			projection := command.Command.Lookup("projection").Document()
			fields, err := projection.Elements()
			if err != nil || len(fields) != 1 || fields[0].Key() != "_id" || fields[0].Value().AsInt64() != 1 {
				t.Fatal("version hints loaded rule bodies")
			}
		}
	})
	t.Run("revocation stops the read before rule lookup", func(t *testing.T) {
		revoked := reflectMongoValue(nil)
		store, seen := mockTaskStore(t, authority[0], authority[1], revoked, mongoWriteAccepted())
		out, err := store.ReadRuntimeLegacyRuleReferences(t.Context(), claimProject, "fixture-worker")
		assertClaimFault(t, err, "UNAUTHORIZED")
		if out != nil || len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("revoked grant reached the rule catalog")
		}
	})
	t.Run("database scope violations release no partial rules", func(t *testing.T) {
		other := latestRule
		other.ID.Rule.Tenant = "foreign"
		replies := append(slices.Clone(replies[:6]), findTasksReply(legacyRuleVersionCollection, other), mongoWriteAccepted())
		store, seen := mockTaskStore(t, replies...)
		out, err := store.ReadRuntimeLegacyRules(t.Context(), claimProject, "fixture-worker")
		if err == nil || out != nil || len(*seen) != len(replies) || (*seen)[7].CommandName != "abortTransaction" {
			t.Fatal("foreign revision was not rejected atomically")
		}
	})
	t.Run("empty bindings are a successful empty result", func(t *testing.T) {
		replies := append(slices.Clone(authority), findTasksReply(legacyRuleBindingCollection), mongoWriteAccepted())
		store, seen := mockTaskStore(t, replies...)
		out, err := store.ReadRuntimeLegacyRules(t.Context(), claimProject, "fixture-worker")
		if err != nil || out == nil || len(out) != 0 || len(*seen) != len(replies) || (*seen)[5].CommandName != "commitTransaction" {
			t.Fatalf("empty rule bindings did not return a committed empty view: %+v (%v)", out, err)
		}
	})
}
