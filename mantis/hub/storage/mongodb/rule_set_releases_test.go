// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"math"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoRuleReleaseFreezesDraftAndReplaysOriginalReceipt(t *testing.T) {
	set, _, file := ruleDraftFixture()
	set.Global = false
	draft, err := storage.RuleDraftDigest([]storage.RuleFileVersion{file.Value})
	if err != nil {
		t.Fatal(err)
	}
	expected := 0
	in := storage.RuleSetReleaseInput{RuleSet: set.ID.Slug, ExpectedRelease: &expected,
		ExpectedDraft: draft, RequestID: "release-2026", Notes: "Ready"}
	fingerprint := strings.Repeat("b", 64)
	const owner = "fixture-owner"
	ok := mongoWriteAccepted()
	authority := append(ownerReviewFence()[:2:2], reflectMongoValue(set))
	writes := append(slices.Clone(authority), findTasksReply(ruleReleaseCollection), findTasksReply(ruleFileCollection, file))
	replies := append(slices.Clone(writes), ok, ok, ok, findTasksReply(ruleSetBindingCollection), ok)
	store, seen := mockTaskStore(t, replies...)

	got, err := store.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, owner, in, "{}", fingerprint)

	if err != nil || got.RuleSet != set.ID.Slug || got.Release != 1 || got.Author != "owner" ||
		!got.CreatedAt.Equal(claimTime) || len(*seen) != len(replies) || (*seen)[9].CommandName != "commitTransaction" {
		t.Fatalf("release did not commit: %+v (%v), commands %d", got, err, len(*seen))
	}
	receipt := handoffReceiptFromInsert[ruleReleaseDocument](t, (*seen)[5].Command)
	frozen := handoffReceiptFromInsert[ruleReleaseFile](t, (*seen)[6].Command)
	if receipt.ID != (ruleReleaseID{Set: set.ID, Release: 1}) || receipt.Defaults != set.Defaults ||
		receipt.Fingerprint != fingerprint || receipt.Request != in.RequestID ||
		frozen.ID.Release != receipt.ID || frozen.ID.Path != file.ID.File.Path ||
		frozen.ID.Target != file.ID.File.Target || frozen.ID.Selector != file.ID.File.Selector || frozen.Version != file.ID.Version {
		t.Fatal("release did not freeze the exact reviewed revision and defaults")
	}
	txn := (*seen)[4].Command.Lookup("txnNumber").AsInt64()
	for _, command := range (*seen)[5:] {
		if command.Command.Lookup("txnNumber").AsInt64() != txn {
			t.Fatal("publication escaped its authorized transaction")
		}
	}
	t.Run("same request after newer releases returns the original result", func(t *testing.T) {
		later := set
		later.LatestRelease = 3
		replies := append(ownerReviewFence()[:2:2], reflectMongoValue(later), findTasksReply(ruleReleaseCollection, receipt), ok)
		peer, seen := mockTaskStore(t, replies...)
		replay, err := peer.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, owner, in, "{}", fingerprint)
		if err != nil || replay != got || len(*seen) != len(replies) || (*seen)[4].CommandName != "commitTransaction" {
			t.Fatalf("original release receipt was not replayed: %+v (%v)", replay, err)
		}
		peer, seen = mockTaskStore(t, replies...)
		_, err = peer.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, owner, in, "{}", strings.Repeat("c", 64))
		assertClaimFault(t, err, "CONFLICT")
		if len(*seen) != len(replies) || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("changed request wrote another release")
		}
	})
	t.Run("failed manifest insert aborts publication", func(t *testing.T) {
		fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		peer, seen := mockTaskStore(t, append(slices.Clone(writes), ok, fail, ok)...)
		got, err := peer.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, owner, in, "{}", fingerprint)
		if err == nil || got.Release != 0 || len(*seen) != 8 || (*seen)[7].CommandName != "abortTransaction" {
			t.Fatalf("failed manifest left an acknowledged release: %+v (%v)", got, err)
		}
	})
	t.Run("stale preview is rejected before any release write", func(t *testing.T) {
		stale := in
		stale.ExpectedDraft = strings.Repeat("d", 64)
		peer, seen := mockTaskStore(t, append(slices.Clone(writes), ok)...)
		_, err := peer.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, owner, stale, "{}", fingerprint)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatal("stale preview wrote release metadata")
		}
	})
	t.Run("uncertain commit exposes only its retryable fault", func(t *testing.T) {
		unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
		reads := []bson.D{
			findTasksReply(credentialCollection, credentialAuthority{Actor: "owner", Channel: "both"}),
			findTasksReply(agentCollection, bson.M{"owner": true}),
			findTasksReply(ruleSetCollection, set),
			findTasksReply(ruleReleaseCollection), ok,
		}
		peer, seen := mockTaskStore(t, append(append(slices.Clone(replies[:9]), unknown, ok), reads...)...)
		result, err := peer.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, owner, in, "{}", fingerprint)
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		want := []string{"abortTransaction", "find", "find", "find", "find", "abortTransaction"}
		var commands []string
		for _, command := range (*seen)[10:] {
			commands = append(commands, command.CommandName)
		}
		if !slices.Equal(commands, want) {
			t.Fatalf("release recovery issued unexpected commands: %v", commands)
		}
		if result != (storage.RuleSetRelease{}) {
			t.Fatalf("unconfirmed result was made visible: %+v", result)
		}
	})
}

func TestMongoRuleReleaseEventsHonorGlobalPinsAndRepositoryFollowers(t *testing.T) {
	set, _, file := ruleDraftFixture()
	set.LatestRelease = 1
	in := storage.RuleSetReleaseInput{RuleSet: set.ID.Slug, ExpectedRelease: &set.LatestRelease, RequestID: "release-next"}
	prior := ruleReleaseDocument{ID: ruleReleaseID{Set: set.ID, Release: 1}, Request: "release-previous",
		Fingerprint: strings.Repeat("a", 64), Defaults: `{"policy":"inherit me"}`, FileCount: 1,
		Value: storage.RuleSetRelease{RuleSet: set.ID.Slug, Release: 1, Author: set.Author, CreatedAt: set.CreatedAt}}
	p1, p2, p3 := projectID{Tenant: set.ID.Tenant, Project: "pinned"},
		projectID{Tenant: set.ID.Tenant, Project: "repository-follows"}, projectID{Tenant: set.ID.Tenant, Project: "implicit"}
	bind := func(p projectID, repo string, pinned *int) ruleSetBindingDocument {
		return ruleSetBindingDocument{ID: ruleSetBindingID{Scope: p, Repository: repo, Slug: set.ID.Slug}, PinnedRelease: pinned}
	}
	pin := 1
	ok := mongoWriteAccepted()
	audience := findTasksReply(ruleSetBindingCollection, bind(p1, "", &pin), bind(p2, "", &pin),
		bind(p2, "one", nil), bind(p2, "two", nil))
	projects := findTasksReply(projectCollection, projectState{ID: p1}, projectState{ID: p2}, projectState{ID: p3})
	replies := append(ownerReviewFence()[:2:2], reflectMongoValue(set), findTasksReply(ruleReleaseCollection),
		findTasksReply(ruleFileCollection, file), findTasksReply(ruleReleaseCollection, prior), ok, ok, ok, audience, projects,
		reflectMongoValue(projectState{ID: p3, EventCursor: 4, LeaseClock: claimTime}), ok, ok,
		reflectMongoValue(projectState{ID: p2, EventCursor: 8, LeaseClock: claimTime}), ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)
	got, err := store.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, "fixture-owner", in, "{}", strings.Repeat("c", 64))
	if err != nil || got.Release != 2 || len(*seen) != len(replies) || (*seen)[17].CommandName != "commitTransaction" {
		t.Fatalf("global release was not committed: %+v (%v), commands %d", got, err, len(*seen))
	}
	newRelease := handoffReceiptFromInsert[ruleReleaseDocument](t, (*seen)[6].Command)
	if newRelease.Defaults != prior.Defaults {
		t.Fatal("publish did not inherit defaults from its previous release")
	}
	for i, index := range []int{13, 16} {
		row := handoffReceiptFromInsert[eventDocument](t, (*seen)[index].Command)
		if row.ID.Scope != []projectID{p3, p2}[i] || row.ID.Cursor != []int64{5, 9}[i] ||
			row.Value.Kind != "rule.released" || row.Value.Status != set.ID.Slug+"@2" {
			t.Fatalf("wrong project audience or revision: %+v", row)
		}
	}
	t.Run("event error aborts manifests and new release head", func(t *testing.T) {
		fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		peer, seen := mockTaskStore(t, append(slices.Clone(replies[:13]), fail, ok)...)
		result, err := peer.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, "fixture-owner", in, "{}", strings.Repeat("c", 64))
		if err == nil || result.Release != 0 || len(*seen) != 15 || (*seen)[14].CommandName != "abortTransaction" {
			t.Fatalf("event failure left acknowledged data: %+v (%v)", result, err)
		}
	})
}

func TestMongoRuleReleaseReadsFrozenBodyAndRejectsIncompleteManifest(t *testing.T) {
	set, _, historical := ruleDraftFixture()
	set.LatestRelease = 2
	receipt := ruleReleaseDocument{ID: ruleReleaseID{Set: set.ID, Release: 1}, Request: "publish-1",
		Fingerprint: strings.Repeat("a", 64), Defaults: `{"try":1}`, FileCount: 1,
		Value: storage.RuleSetRelease{RuleSet: set.ID.Slug, Release: 1, Author: set.Author, CreatedAt: set.CreatedAt}}
	file := ruleReleaseFile{ID: ruleReleaseFileID{Release: receipt.ID, Path: historical.ID.File.Path,
		Target: historical.ID.File.Target, Selector: historical.ID.File.Selector}, Version: historical.ID.Version}
	ok := mongoWriteAccepted()
	permit := append(ownerReviewFence()[:2:2], findTasksReply(ruleSetCollection, set), findTasksReply(ruleReleaseCollection, receipt))
	t.Run("reads the historical body with the release defaults", func(t *testing.T) {
		replies := append(slices.Clone(permit), findTasksReply(ruleReleaseFileCollection, file), findTasksReply(ruleFileCollection, historical), ok)
		store, seen := mockTaskStore(t, replies...)
		out, err := store.ReadRuntimeRuleRelease(t.Context(), set.ID.Tenant, "fixture-owner", set.ID.Slug, 1)
		if err != nil || out.Release != 1 || len(out.Files) != 1 || out.Files[0].Body != historical.Value.Body ||
			out.DefaultVars["try"] != float64(1) || len(*seen) != len(replies) || (*seen)[6].CommandName != "commitTransaction" {
			t.Fatalf("historical body was not available: %+v (%v)", out, err)
		}
		filter := (*seen)[5].Command.Lookup("filter").Document()
		if filter.Lookup("_id", "version").AsInt64() != int64(file.Version) ||
			filter.Lookup("_id", "selector").StringValue() != file.ID.Selector {
			t.Fatal("historical release queried a mutable draft head")
		}
	})
	t.Run("missing manifest entry suppresses the entire release", func(t *testing.T) {
		replies := append(slices.Clone(permit), findTasksReply(ruleReleaseFileCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		out, err := store.ReadRuntimeRuleRelease(t.Context(), set.ID.Tenant, "fixture-owner", set.ID.Slug, 1)
		if err == nil || out.Files != nil || len(*seen) != len(replies) || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatalf("unverified release returned data: %+v (%v)", out, err)
		}
	})
	foreign := file
	foreign.ID.Release.Set.Tenant = "foreign"
	changed := historical
	changed.ID.Version++
	for _, tc := range []struct {
		name    string
		replies []bson.D
	}{
		{"foreign manifest row", append(slices.Clone(permit), findTasksReply(ruleReleaseFileCollection, foreign), ok)},
		{"missing immutable body", append(slices.Clone(permit), findTasksReply(ruleReleaseFileCollection, file), findTasksReply(ruleFileCollection), ok)},
		{"wrong immutable body", append(slices.Clone(permit), findTasksReply(ruleReleaseFileCollection, file), findTasksReply(ruleFileCollection, changed), ok)},
		{"missing release metadata", append(slices.Clone(permit[:3]), findTasksReply(ruleReleaseCollection), ok)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer, seen := mockTaskStore(t, tc.replies...)
			got, err := peer.ReadRuntimeRuleRelease(t.Context(), set.ID.Tenant, "fixture-owner", set.ID.Slug, 1)
			if err == nil || got.Files != nil || len(*seen) != len(tc.replies) || (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
				t.Fatalf("invalid release was exposed: %+v (%v)", got, err)
			}
		})
	}
}

func TestMongoRuleReleaseFailureBoundaries(t *testing.T) {
	set, _, file := ruleDraftFixture()
	expected := 0
	in := storage.RuleSetReleaseInput{RuleSet: set.ID.Slug, ExpectedRelease: &expected, RequestID: "publish",
		DefaultVars: map[string]any{}}
	fingerprint := strings.Repeat("a", 64)
	ok := mongoWriteAccepted()
	fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
	owner := ownerReviewFence()[:2:2]
	check := append(owner, reflectMongoValue(set), findTasksReply(ruleReleaseCollection))
	draft := append(slices.Clone(check), findTasksReply(ruleFileCollection, file))
	afterHead := append(slices.Clone(draft), ok, ok, ok)
	wrongBinding := ruleSetBindingDocument{ID: ruleSetBindingID{Scope: projectID{Tenant: "foreign", Project: "demo"}, Slug: set.ID.Slug}}
	overflow := set
	overflow.LatestRelease = math.MaxInt
	wrongRelease := ruleReleaseDocument{ID: ruleReleaseID{Set: set.ID, Release: 1}, Request: "other-request"}
	for _, tc := range []struct {
		name, token, defaults, code string
		in                          storage.RuleSetReleaseInput
		replies                     []bson.D
	}{
		{"invalid request", "fixture-owner", "{}", "VALIDATION", storage.RuleSetReleaseInput{}, nil},
		{"invalid defaults", "fixture-owner", "[]", "VALIDATION", in, nil},
		{"wrong Owner", "fixture-worker", "{}", "FORBIDDEN", in, append(claimFenceReplies()[:2:2], ok)},
		{"missing set fence", "fixture-owner", "{}", "NOT_FOUND", in, append(owner, reflectMongoValue(nil), ok)},
		{"stale release base", "fixture-owner", "{}", "VERSION_CONFLICT", in, append(owner, reflectMongoValue(overflow), findTasksReply(ruleReleaseCollection), ok)},
		{"version overflow", "fixture-owner", "{}", "", storage.RuleSetReleaseInput{RuleSet: set.ID.Slug, ExpectedRelease: &overflow.LatestRelease, RequestID: "publish"},
			append(owner, reflectMongoValue(overflow), findTasksReply(ruleReleaseCollection), ok)},
		{"corrupt prior receipt", "fixture-owner", "{}", "", in, append(owner, reflectMongoValue(set), findTasksReply(ruleReleaseCollection, wrongRelease), ok)},
		{"no draft", "fixture-owner", "{}", "CONFLICT", in, append(slices.Clone(check), findTasksReply(ruleFileCollection), ok)},
		{"draft query failed", "fixture-owner", "{}", "", in, append(slices.Clone(check), fail, ok)},
		{"receipt insert failed", "fixture-owner", "{}", "", in, append(slices.Clone(draft), fail, ok)},
		{"head vanished", "fixture-owner", "{}", "", in, append(slices.Clone(draft), ok, ok, bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}}, ok)},
		{"audience query failed", "fixture-owner", "{}", "", in, append(slices.Clone(afterHead), fail, ok)},
		{"cross tenant audience", "fixture-owner", "{}", "", in, append(slices.Clone(afterHead), findTasksReply(ruleSetBindingCollection, wrongBinding), ok)},
		{"global targets unavailable", "fixture-owner", "{}", "", in, append(slices.Clone(afterHead), findTasksReply(ruleSetBindingCollection), fail, ok)},
		{"global target outside tenant", "fixture-owner", "{}", "", in, append(slices.Clone(afterHead), findTasksReply(ruleSetBindingCollection),
			findTasksReply(projectCollection, projectState{ID: wrongBinding.ID.Scope}), ok)},
		{"target project fence failed", "fixture-owner", "{}", "NOT_FOUND", in, append(slices.Clone(afterHead), findTasksReply(ruleSetBindingCollection),
			findTasksReply(projectCollection, projectState{ID: keyForProject(claimProject)}), reflectMongoValue(nil), ok)},
		{"target project fence returned a foreign scope", "fixture-owner", "{}", "", in, append(slices.Clone(afterHead), findTasksReply(ruleSetBindingCollection),
			findTasksReply(projectCollection, projectState{ID: keyForProject(claimProject)}),
			reflectMongoValue(projectState{ID: wrongBinding.ID.Scope, LeaseClock: claimTime}), ok)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, seen := mockTaskStore(t, tc.replies...)
			got, err := store.ReleaseRuntimeRuleSet(t.Context(), set.ID.Tenant, tc.token, tc.in, tc.defaults, fingerprint)
			if err == nil || got.Release != 0 || len(*seen) != len(tc.replies) ||
				(len(*seen) != 0 && (*seen)[len(*seen)-1].CommandName != "abortTransaction") {
				t.Fatalf("publication crossed a failed boundary: %+v (%v), commands %d", got, err, len(*seen))
			}
			if tc.code != "" {
				assertClaimFault(t, err, tc.code)
			}
		})
	}
}
