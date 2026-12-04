// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func ruleCatalogFixture() (projectID, storage.RuleSetScope, repositoryBinding, []ruleSetDocument, []ruleSetBindingDocument) {
	p := keyForProject(claimProject)
	scope := storage.RuleSetScope{Project: p.Project, RepositoryID: "docs"}
	repo := repositoryBinding{ID: repositoryID{Scope: p, Repo: scope.RepositoryID}, Remote: "example.org/team/code", OpenSpecRoot: "openspec"}
	global, _, _ := ruleDraftFixture()
	global.LatestRelease = 4
	bound, unpublished := global, global
	bound.ID.Slug, bound.Global, bound.LatestRelease = "checks", false, 3
	unpublished.ID.Slug, unpublished.LatestRelease = "unpublished", 0
	pin := 2
	bindings := []ruleSetBindingDocument{
		{ID: ruleSetBindingID{Scope: p, Slug: global.ID.Slug}, PinnedRelease: &pin, Priority: 5},
		{ID: ruleSetBindingID{Scope: p, Slug: bound.ID.Slug}, Priority: -2},
		{ID: ruleSetBindingID{Scope: p, Repository: repo.ID.Repo, Slug: global.ID.Slug}, Priority: -9},
	}
	return p, scope, repo, []ruleSetDocument{unpublished, global, bound}, bindings
}

func ruleCatalogReader(p projectID) []bson.D {
	return append(claimFenceReplies()[:2:2], reflectMongoValue(bson.M{"scope": "read"}),
		findTasksReply(projectCollection, projectState{ID: p}))
}

func TestMongoRuleCatalogOrdersGlobalProjectAndRepositorySelections(t *testing.T) {
	p, scope, repo, sets, bindings := ruleCatalogFixture()
	ok := mongoWriteAccepted()
	replies := append(ruleCatalogReader(p), findTasksReply(repositoryCollection, repo),
		findTasksReply(ruleSetBindingCollection, bindings[0], bindings[1], bindings[2]),
		findTasksReply(ruleSetCollection, sets[0], sets[1], sets[2]), ok)
	store, seen := mockTaskStore(t, replies...)

	got, err := store.ListRuntimeRuleSets(t.Context(), p.Tenant, "fixture-worker", scope)

	if err != nil || len(got) != 3 || got[0].RuleSet != sets[1].ID.Slug || got[0].Release != 2 || got[0].Priority != 5 ||
		got[1].RuleSet != sets[2].ID.Slug || got[1].Release != 3 || got[2].RepositoryID != repo.ID.Repo || got[2].Release != 4 ||
		len(*seen) != len(replies) || (*seen)[7].CommandName != "commitTransaction" {
		t.Fatalf("scope or precedence were not resolved: %+v (%v)", got, err)
	}
	txn := (*seen)[3].Command.Lookup("txnNumber").AsInt64()
	for _, event := range (*seen)[4:] {
		if event.Command.Lookup("txnNumber").AsInt64() != txn {
			t.Fatal("rule catalog escaped the credential and project snapshot")
		}
	}
	bind := (*seen)[5].Command.Lookup("filter").Document()
	if bind.Lookup("_id.tenant").StringValue() != p.Tenant || bind.Lookup("_id.project").StringValue() != p.Project ||
		bind.Lookup("_id.repository", "$in").Type == 0 {
		t.Fatal("binding query was not isolated to the project and repository")
	}
}

func TestMongoRuleCatalogScopedReadHonorsReleaseCeilingAndLabelPrivacy(t *testing.T) {
	p, _, _, sets, bindings := ruleCatalogFixture()
	set := sets[1]
	v := *bindings[0].PinnedRelease
	_, _, label := ruleDraftFixture()
	static := label
	static.ID.File.Path, static.Value.LogicalPath = "rules/static.md", "rules/static.md"
	static.ID.File.Selector, static.Value.AppliesToLabels = "[]", nil
	receipt := ruleReleaseDocument{ID: ruleReleaseID{Set: set.ID, Release: v}, Request: "release-active",
		Fingerprint: strings.Repeat("a", 64), Defaults: "{}", FileCount: 2,
		Value: storage.RuleSetRelease{RuleSet: set.ID.Slug, Release: v, Author: set.Author, CreatedAt: set.CreatedAt}}
	ref := func(file ruleFileDocument) ruleReleaseFile {
		return ruleReleaseFile{ID: ruleReleaseFileID{Release: receipt.ID, Path: file.ID.File.Path,
			Target: file.ID.File.Target, Selector: file.ID.File.Selector}, Version: file.ID.Version}
	}
	permit := append(ruleCatalogReader(p), findTasksReply(ruleSetBindingCollection, bindings[0]), findTasksReply(ruleSetCollection, set))
	in := storage.RuleSetQuery{RuleSetScope: storage.RuleSetScope{Project: p.Project}, RuleSet: set.ID.Slug}
	ok := mongoWriteAccepted()
	t.Run("static release skips label-specific bodies", func(t *testing.T) {
		replies := append(slices.Clone(permit), findTasksReply(ruleReleaseCollection, receipt), findTasksReply(ruleReleaseFileCollection, ref(label), ref(static)),
			findTasksReply(ruleFileCollection, static), ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeRuleSet(t.Context(), p.Tenant, "fixture-worker", in)
		if err != nil || got.Release != v || len(got.Files) != 1 || got.Files[0].LogicalPath != static.ID.File.Path ||
			len(*seen) != len(replies) || (*seen)[9].CommandName != "commitTransaction" {
			t.Fatalf("wrong visible release files: %+v (%v)", got, err)
		}
		if (*seen)[8].Command.Lookup("filter", "_id", "path").StringValue() != static.ID.File.Path {
			t.Fatal("static lookup loaded the task-specific body")
		}
	})
	t.Run("a release beyond the pin is hidden", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(slices.Clone(permit), ok)...)
		newer := in
		newer.Release = v + 1
		_, err := peer.ReadRuntimeRuleSet(t.Context(), p.Tenant, "fixture-worker", newer)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != len(permit)+1 || (*seen)[6].CommandName != "abortTransaction" {
			t.Fatal("a hidden release was queried")
		}
	})
	t.Run("only an Owner can view the draft", func(t *testing.T) {
		replies := append(ruleCatalogReader(p), ok)
		peer, seen := mockTaskStore(t, replies...)
		draft := in
		draft.Draft = true
		_, err := peer.ReadRuntimeRuleSet(t.Context(), p.Tenant, "fixture-worker", draft)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != len(replies) || (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
			t.Fatal("ordinary Agent queried draft metadata")
		}
	})
	t.Run("missing published metadata returns not found", func(t *testing.T) {
		replies := append(slices.Clone(permit), findTasksReply(ruleReleaseCollection), ok)
		peer, _ := mockTaskStore(t, replies...)
		_, err := peer.ReadRuntimeRuleSet(t.Context(), p.Tenant, "fixture-worker", in)
		assertClaimFault(t, err, "NOT_FOUND")
	})
	t.Run("invalid request performs no database work", func(t *testing.T) {
		peer, seen := mockTaskStore(t)
		draft := in
		draft.Draft, draft.Release = true, 1
		_, err := peer.ReadRuntimeRuleSet(t.Context(), p.Tenant, "fixture-worker", draft)
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 0 {
			t.Fatal("ambiguous draft and release query reached the database")
		}
	})
}

func TestMongoRuleCatalogTenantOwnerCanInspectUnpublishedDraft(t *testing.T) {
	p, _, _, sets, _ := ruleCatalogFixture()
	unpublished := sets[0]
	unpublished.Global = false
	owner := ownerReviewFence()[:2:2]
	ok := mongoWriteAccepted()
	t.Run("tenant catalog includes an unpublished set", func(t *testing.T) {
		replies := append(owner, findTasksReply(ruleSetCollection, unpublished, sets[1]), ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ListRuntimeRuleSets(t.Context(), p.Tenant, "fixture-owner", storage.RuleSetScope{})
		if err != nil || len(got) != 2 || got[1].RuleSet != unpublished.ID.Slug || got[1].Release != 0 ||
			len(*seen) != len(replies) || (*seen)[2].Command.Lookup("filter", "_id.tenant").StringValue() != p.Tenant {
			t.Fatalf("tenant catalog lost its unpublished rule: %+v (%v)", got, err)
		}
	})
	t.Run("unpublished draft keeps its original defaults", func(t *testing.T) {
		replies := append(owner, findTasksReply(ruleSetCollection, unpublished), findTasksReply(ruleSetCollection, unpublished),
			findTasksReply(ruleFileCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeRuleSet(t.Context(), p.Tenant, "fixture-owner", storage.RuleSetQuery{RuleSet: unpublished.ID.Slug, Draft: true})
		if err != nil || !got.Draft || got.Release != 0 || got.DefaultVars["mode"] != "strict" || got.DraftDigest == "" ||
			len(*seen) != len(replies) || (*seen)[5].CommandName != "commitTransaction" {
			t.Fatalf("Owner could not read unpublished draft: %+v (%v)", got, err)
		}
	})
	t.Run("draft above a released set uses its effective release defaults", func(t *testing.T) {
		set := sets[1]
		release := ruleReleaseDocument{ID: ruleReleaseID{Set: set.ID, Release: set.LatestRelease}, Request: "release-active",
			Fingerprint: strings.Repeat("b", 64), Defaults: `{"mode":"published"}`, FileCount: 1,
			Value: storage.RuleSetRelease{RuleSet: set.ID.Slug, Release: set.LatestRelease, Author: set.Author, CreatedAt: set.CreatedAt}}
		replies := append(owner, findTasksReply(ruleSetCollection, set), findTasksReply(ruleReleaseCollection, release),
			findTasksReply(ruleFileCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeRuleSet(t.Context(), p.Tenant, "fixture-owner", storage.RuleSetQuery{RuleSet: set.ID.Slug, Draft: true})
		if err != nil || !got.Draft || got.DefaultVars["mode"] != "published" || len(*seen) != len(replies) {
			t.Fatalf("Owner draft used stale base variables: %+v (%v)", got, err)
		}
	})
}

func TestMongoRuleCatalogRejectsUnauthorizedOrInconsistentScopes(t *testing.T) {
	p, scope, repo, sets, bindings := ruleCatalogFixture()
	ok := mongoWriteAccepted()
	noGrant := append(claimFenceReplies()[:2:2], reflectMongoValue(nil), ok)
	allowed := ruleCatalogReader(p)
	available := append(slices.Clone(allowed), findTasksReply(repositoryCollection, repo))
	readWithBindings := append(slices.Clone(available), findTasksReply(ruleSetBindingCollection, bindings[0], bindings[1], bindings[2]))
	fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
	foreign := sets[1]
	foreign.ID.Tenant = "foreign"
	badBinding := bindings[1]
	badBinding.ID.Scope.Tenant = "foreign"
	tooNew := bindings[0]
	v := sets[1].LatestRelease + 1
	tooNew.PinnedRelease = &v
	for _, tc := range []struct {
		name, code string
		scope      storage.RuleSetScope
		replies    []bson.D
	}{
		{"repository without project", "VALIDATION", storage.RuleSetScope{RepositoryID: scope.RepositoryID}, nil},
		{"revoked grant", "UNAUTHORIZED", scope, noGrant},
		{"repository not bound", "NOT_FOUND", scope, append(slices.Clone(allowed), findTasksReply(repositoryCollection), ok)},
		{"unsupported repository lookup", "", scope, append(slices.Clone(allowed), fail, ok)},
		{"binding lookup unavailable", "", scope, append(slices.Clone(available), fail, ok)},
		{"foreign binding", "", scope, append(slices.Clone(available), findTasksReply(ruleSetBindingCollection, badBinding), ok)},
		{"duplicate binding", "", scope, append(slices.Clone(available), findTasksReply(ruleSetBindingCollection, bindings[0], bindings[0]), ok)},
		{"set lookup unavailable", "", scope, append(slices.Clone(readWithBindings), fail, ok)},
		{"foreign set", "", scope, append(slices.Clone(readWithBindings), findTasksReply(ruleSetCollection, foreign), ok)},
		{"missing bound set", "", scope, append(slices.Clone(readWithBindings), findTasksReply(ruleSetCollection, sets[1]), ok)},
		{"pin above latest release", "", scope, append(slices.Clone(available), findTasksReply(ruleSetBindingCollection, tooNew),
			findTasksReply(ruleSetCollection, sets[1]), ok)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, seen := mockTaskStore(t, tc.replies...)
			got, err := store.ListRuntimeRuleSets(t.Context(), p.Tenant, "fixture-worker", tc.scope)
			if err == nil || got != nil || len(*seen) != len(tc.replies) ||
				(len(*seen) != 0 && (*seen)[len(*seen)-1].CommandName != "abortTransaction") {
				t.Fatalf("invalid scope returned a catalog: %+v (%v), commands %d", got, err, len(*seen))
			}
			if tc.code != "" {
				assertClaimFault(t, err, tc.code)
			}
		})
	}
}

func TestMongoRuleCatalogSessionReferencesCombineOldAndNewVersions(t *testing.T) {
	p, _, _, sets, bindings := ruleCatalogFixture()
	id := legacyRuleID{Tenant: p.Tenant, Slug: "legacy-security"}
	legacy := legacyRuleBinding{ID: legacyRuleBindingID{Scope: p, Slug: id.Slug}}
	revision := legacyRuleDocument{ID: legacyRuleVersionID{Rule: id, Version: 3}}
	ok := mongoWriteAccepted()
	replies := append(ruleCatalogReader(p), findTasksReply(legacyRuleBindingCollection, legacy), findTasksReply(legacyRuleVersionCollection, revision),
		findTasksReply(ruleSetBindingCollection, bindings[0], bindings[1]), findTasksReply(ruleSetCollection, sets[1], sets[2]), ok)
	store, seen := mockTaskStore(t, replies...)
	got, err := store.ReadRuntimeRuleReferences(t.Context(), claimProject, "fixture-worker")
	want := []storage.RuleVersionReference{{Slug: id.Slug, Version: 3},
		{Slug: sets[1].ID.Slug, Version: 2}, {Slug: sets[2].ID.Slug, Version: 3}}
	if err != nil || !slices.Equal(got, want) || len(*seen) != len(replies) || (*seen)[8].CommandName != "commitTransaction" {
		t.Fatalf("session references lost compatible rule versions: %+v (%v)", got, err)
	}
	if (*seen)[5].Command.Lookup("projection", "_id").AsInt64() != 1 ||
		(*seen)[7].Command.Lookup("projection", "defaults").AsInt64() != 0 {
		t.Fatal("session references included rule contents or defaults")
	}
}
