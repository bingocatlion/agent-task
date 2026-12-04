// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoRuleBindingPinUnpinAndCompareAndSet(t *testing.T) {
	set, _, _ := ruleDraftFixture()
	set.LatestRelease = 2
	p := keyForProject(claimProject)
	v := 1
	pin := storage.RuleSetBinding{Project: p.Project, RuleSet: set.ID.Slug, PinnedRelease: &v, Priority: 4,
		Expected: &storage.RuleSetBindingExpectation{}}
	coord := ruleSetBindingID{Scope: p, Slug: set.ID.Slug}
	row := ruleSetBindingDocument{ID: coord, PinnedRelease: &v, Priority: pin.Priority}
	receipt := ruleReleaseDocument{ID: ruleReleaseID{Set: set.ID, Release: v}, Request: "release-1",
		Fingerprint: strings.Repeat("a", 64), Defaults: "{}", FileCount: 1,
		Value: storage.RuleSetRelease{RuleSet: set.ID.Slug, Release: v, Author: "owner", CreatedAt: claimTime}}
	ok := mongoWriteAccepted()
	permit := append(ownerReviewFence()[:2:2], reflectMongoValue(set), ownerReviewFence()[2])
	const owner = "fixture-owner"
	t.Run("pin exactly one release and publish its project event", func(t *testing.T) {
		replies := append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection), findTasksReply(ruleReleaseCollection, receipt), ok, ok, ok, ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.SetRuntimeRuleBinding(t.Context(), p.Tenant, owner, pin, false)
		if err != nil || got.PinnedRelease == nil || *got.PinnedRelease != v || got.Expected != nil ||
			len(*seen) != len(replies) || (*seen)[9].CommandName != "commitTransaction" {
			t.Fatalf("binding was not committed: %+v (%v)", got, err)
		}
		event := handoffReceiptFromInsert[eventDocument](t, (*seen)[8].Command)
		if event.ID.Scope != p || event.Value.Kind != "project.rules_changed" || event.Value.Status != pin.RuleSet {
			t.Fatalf("wrong rule binding event: %+v", event)
		}
	})
	t.Run("compare and set rejects a concurrent edit", func(t *testing.T) {
		replies := append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection, row), ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.SetRuntimeRuleBinding(t.Context(), p.Tenant, owner, pin, false)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != len(replies) || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatal("stale binding reached a write")
		}
	})
	t.Run("unpin removes the explicit binding atomically", func(t *testing.T) {
		remove := pin
		remove.Expected = &storage.RuleSetBindingExpectation{Exists: true, PinnedRelease: &v, Priority: row.Priority}
		replies := append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection, row), ok, ok, ok, ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.SetRuntimeRuleBinding(t.Context(), p.Tenant, owner, remove, true)
		if err != nil || len(*seen) != len(replies) || (*seen)[5].CommandName != "delete" ||
			(*seen)[8].CommandName != "commitTransaction" {
			t.Fatalf("unbinding failed: %v", err)
		}
	})
	t.Run("unchanged pin does not emit an event", func(t *testing.T) {
		in := pin
		in.Expected = nil
		replies := append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection, row), ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.SetRuntimeRuleBinding(t.Context(), p.Tenant, owner, in, false)
		if err != nil || len(*seen) != len(replies) || (*seen)[5].CommandName != "commitTransaction" {
			t.Fatalf("unchanged binding emitted a write: %v", err)
		}
	})
	t.Run("follow resolves the current release and stores an unpinned binding", func(t *testing.T) {
		in := pin
		in.PinnedRelease, in.Expected = nil, nil
		latest := receipt
		latest.ID.Release, latest.Value.Release = 2, 2
		replies := append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection, row),
			findTasksReply(ruleReleaseCollection, latest), ok, ok, ok, ok)
		store, seen := mockTaskStore(t, replies...)
		out, err := store.SetRuntimeRuleBinding(t.Context(), p.Tenant, owner, in, false)
		if err != nil || out.PinnedRelease != nil || len(*seen) != len(replies) ||
			(*seen)[5].Command.Lookup("filter", "_id.release").AsInt64() != 2 ||
			mongoUpdateFields(t, (*seen)[6].Command).Lookup("pinned_release").Type != 0 {
			t.Fatalf("follow binding did not resolve latest: %+v (%v)", out, err)
		}
	})
	t.Run("unavailable release cannot change binding", func(t *testing.T) {
		replies := append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection), findTasksReply(ruleReleaseCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.SetRuntimeRuleBinding(t.Context(), p.Tenant, owner, pin, false)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != len(replies) || (*seen)[6].CommandName != "abortTransaction" {
			t.Fatal("binding replaced a nonexistent release")
		}
	})
	t.Run("repository must exist in the selected project", func(t *testing.T) {
		in := pin
		in.RepositoryID = "unbound"
		replies := append(slices.Clone(permit), findTasksReply(repositoryCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.SetRuntimeRuleBinding(t.Context(), p.Tenant, owner, in, false)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != len(replies) || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatal("wrong repository reached rule binding write")
		}
	})
	t.Run("removing a missing binding is a no-op", func(t *testing.T) {
		in := pin
		in.Expected = nil
		replies := append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.SetRuntimeRuleBinding(t.Context(), p.Tenant, owner, in, true)
		if err != nil || len(*seen) != len(replies) || (*seen)[5].CommandName != "commitTransaction" {
			t.Fatalf("removing a missing binding wrote data: %v", err)
		}
	})
	badProject := projectState{ID: projectID{Tenant: "foreign", Project: p.Project}, LeaseClock: claimTime}
	badBinding := row
	badBinding.ID.Scope.Tenant = "foreign"
	fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
	for _, tc := range []struct {
		name, token, code string
		replies           []bson.D
	}{
		{"non Owner", "fixture-worker", "FORBIDDEN", append(claimFenceReplies()[:2:2], ok)},
		{"missing set", owner, "NOT_FOUND", append(ownerReviewFence()[:2:2], reflectMongoValue(nil), ok)},
		{"missing project", owner, "NOT_FOUND", append(slices.Clone(permit[:3]), reflectMongoValue(nil), ok)},
		{"project fence wrong scope", owner, "", append(slices.Clone(permit[:3]), reflectMongoValue(badProject), ok)},
		{"bad existing binding", owner, "", append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection, badBinding), ok)},
		{"binding lookup failed", owner, "", append(slices.Clone(permit), fail, ok)},
		{"read candidate release failed", owner, "", append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection), fail, ok)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer, seen := mockTaskStore(t, tc.replies...)
			out, err := peer.SetRuntimeRuleBinding(t.Context(), p.Tenant, tc.token, pin, false)
			if err == nil || out.Project != "" || len(*seen) != len(tc.replies) || (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
				t.Fatalf("invalid binding left visible state: %+v (%v)", out, err)
			}
			if tc.code != "" {
				assertClaimFault(t, err, tc.code)
			}
		})
	}
}
