// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoRuleSyncOverviewUsesReporterAccessWithoutExposingOtherWorkspaces(t *testing.T) {
	in, rules := ruleSyncFixture()
	p := keyForProject(claimProject)
	makeRow := func(principal, workspace, digest string) ruleSyncDocument {
		scope := in.RuleSyncScope
		scope.WorkspaceID = strings.Repeat(workspace, 64)
		return ruleSyncDocument{ID: makeRuleSyncID(p, principal, scope), Value: storage.RuleSyncReceipt{RuleSyncScope: scope,
			Principal: principal, Revision: 1, RequestID: in.RequestID, ManifestDigest: digest, SyncedAt: claimTime}}
	}
	fresh := makeRow("agent", "a", in.ManifestDigest)
	stale := makeRow("agent", "b", strings.Repeat("c", 64))
	unavailable := makeRow("revoked", "a", in.ManifestDigest)
	ok := mongoWriteAccepted()
	t.Run("Owner reevaluates with reporter grants and reuses its digest", func(t *testing.T) {
		permit := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}))
		agent := managedAgent{ID: agentID{Tenant: p.Tenant, Actor: "agent"}, Name: "Planner", Active: true}
		grant := managedGrant{ID: grantID{Tenant: p.Tenant, Project: p.Project, Actor: "agent"}, Scope: "write", Active: true, CredentialEpoch: 3}
		allowed := append(permit, findTasksReply(ruleSyncCollection, fresh, stale, unavailable),
			findTasksReply(agentCollection, agent), findTasksReply(grantCollection, grant), findTasksReply(credentialCollection, bson.M{"_id": "present"}))
		replies := append(slices.Clone(allowed), rules...)
		replies = append(replies, findTasksReply(agentCollection), ok)
		calls := 0
		render := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
			calls++
			return in.ManifestDigest, nil
		}
		peer, seen := mockTaskStore(t, replies...)
		got, err := peer.ListRuntimeRuleSyncStatuses(t.Context(), claimProject, "fixture-owner", render)
		if err != nil || len(got) != 3 || got[0].State != "current" || got[1].State != "out_of_date" ||
			got[2].State != "unavailable" || calls != 1 || len(*seen) != len(replies) {
			t.Fatalf("unexpected workspace overview: %+v (%v)", got, err)
		}
		filter := (*seen)[6].Command.Lookup("filter").Document()
		if filter.Lookup("grant_epoch").AsInt64() != 3 || !filter.Lookup("active").Boolean() || filter.Lookup("$expr").Type == 0 {
			t.Fatal("workspace overview ignored reporter credential lifetime or grant generation")
		}
	})
	t.Run("members only list their own recent reports", func(t *testing.T) {
		reader := ruleCatalogReader(p)
		replies := append(slices.Clone(reader), findTasksReply(ruleSyncCollection, fresh), ok)
		peer, seen := mockTaskStore(t, replies...)
		got, err := peer.ListRuntimeRuleSyncReceipts(t.Context(), claimProject, "fixture-worker")
		if err != nil || len(got) != 1 || got[0].Principal != "agent" || len(*seen) != len(replies) ||
			(*seen)[4].Command.Lookup("filter", "_id.principal").StringValue() != "agent" ||
			(*seen)[4].Command.Lookup("limit").AsInt64() != ruleSyncOverviewLimit {
			t.Fatalf("workspace listing was not scoped or bounded: %+v (%v)", got, err)
		}
		peer, seen = mockTaskStore(t, append(slices.Clone(reader), findTasksReply(ruleSyncCollection, unavailable), ok)...)
		got, err = peer.ListRuntimeRuleSyncReceipts(t.Context(), claimProject, "fixture-worker")
		if err == nil || got != nil || len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatal("workspace listing exposed a foreign Agent")
		}
	})
	t.Run("revoked reporter credentials are never rendered", func(t *testing.T) {
		permit := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}))
		person := managedAgent{ID: agentID{Tenant: p.Tenant, Actor: "agent"}, Active: true}
		grant := managedGrant{ID: grantID{Tenant: p.Tenant, Project: p.Project, Actor: "agent"}, Scope: "write", Active: true}
		base := append(permit, findTasksReply(ruleSyncCollection, fresh), findTasksReply(agentCollection, person))
		calls := 0
		render := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
			calls++
			return in.ManifestDigest, nil
		}
		for _, replies := range [][]bson.D{
			append(slices.Clone(base), findTasksReply(grantCollection), ok),
			append(slices.Clone(base), findTasksReply(grantCollection, grant), findTasksReply(credentialCollection), ok),
		} {
			peer, seen := mockTaskStore(t, replies...)
			got, err := peer.ListRuntimeRuleSyncStatuses(t.Context(), claimProject, "fixture-owner", render)
			if err != nil || len(got) != 1 || got[0].State != "unavailable" || calls != 0 || len(*seen) != len(replies) {
				t.Fatalf("a revoked reporter got a current manifest: %+v (%v)", got, err)
			}
		}
	})
	t.Run("missing repository is unavailable while other failures abort", func(t *testing.T) {
		repo := fresh
		repo.ID.Repository, repo.Value.RepositoryID = "unbound", "unbound"
		render := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
			return in.ManifestDigest, nil
		}
		base := append(ruleCatalogReader(p), findTasksReply(ruleSyncCollection, repo))
		peer, _ := mockTaskStore(t, append(slices.Clone(base), findTasksReply(repositoryCollection), ok)...)
		got, err := peer.ListRuntimeRuleSyncStatuses(t.Context(), claimProject, "fixture-worker", render)
		if err != nil || len(got) != 1 || got[0].State != "unavailable" {
			t.Fatalf("missing repository took down the overview: %+v (%v)", got, err)
		}
		fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		for _, replies := range [][]bson.D{
			append(slices.Clone(base), fail, ok),
			append(slices.Clone(base[:4]), fail, ok),
		} {
			peer, seen := mockTaskStore(t, replies...)
			got, err := peer.ListRuntimeRuleSyncStatuses(t.Context(), claimProject, "fixture-worker", render)
			if err == nil || got != nil || len(*seen) != len(replies) || (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
				t.Fatal("overview masked an unexpected storage error")
			}
		}
	})
}
