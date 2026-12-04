// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

func TestMongoTeamRuntimeServesAuthenticatedRuleManagement(t *testing.T) {
	p, _, _, sets, _ := ruleCatalogFixture()
	token := strings.Repeat("a", 48)
	ok := mongoWriteAccepted()
	replies := []bson.D{
		reflectMongoValue(bson.M{"bootstrap_digest": digestCredential(token)}), ok, ok,
		findTasksReply(credentialCollection, bson.M{"actor": "owner", "channel": "both"}),
		findTasksReply(agentCollection, bson.M{"owner": true}), ok,
	}
	replies = append(replies, ownerReviewFence()[:2]...)
	replies = append(replies, findTasksReply(projectCollection, projectState{ID: p}),
		findTasksReply(ruleSetBindingCollection),
		findTasksReply(ruleSetCollection, sets[1]),
		findTasksReply(ruleSetCollection, sets[0], sets[1]),
		findTasksReply(ruleOverrideCollection), ok)
	store, seen := mockTaskStore(t, replies...)
	runtime, err := hub.NewTeamRuntime(t.Context(), store, p.Tenant, token, "")
	if err != nil {
		t.Fatal(err)
	}
	handler := runtime.Handler()
	path := hub.APIPrefix + "/projects/" + p.Project + "/rule-management"
	for _, req := range []struct {
		path string
		code int
	}{{"/healthz", http.StatusOK}, {path, http.StatusUnauthorized}} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, req.path, nil))
		if w.Code != req.code || len(*seen) != 3 {
			t.Fatalf("%s = %d; expected %d without database access after bootstrap", req.path, w.Code, req.code)
		}
	}
	authenticated := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
	authenticated.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, authenticated)
	if w.Code != http.StatusOK {
		t.Fatalf("GET %s returned %d: %s", path, w.Code, w.Body.String())
	}
	var view hub.RuleManagement
	if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	if len(view.PublishedRuleSets) != 1 || view.PublishedRuleSets[0].RuleSet != sets[1].ID.Slug ||
		len(view.EditableRuleSets) != 2 || !view.CanEditOverrides || view.Variables == nil || len(*seen) != len(replies) {
		t.Fatalf("incomplete rule management response: %+v; database commands %d", view, len(*seen))
	}
}

func TestMongoRuleManagementOwnerReadsExactBindingsAndOverrideKeys(t *testing.T) {
	p, scope, repo, sets, bindings := ruleCatalogFixture()
	vars := ruleVariableState{Revision: 4, Name: "Docs Hub", Raw: `{"strict":true}`}
	project := projectState{ID: p, RuleVars: &vars}
	override := ruleOverrideDocument{ID: ruleOverrideID{Scope: p, Repository: repo.ID.Repo, Path: "rules/review.md", Target: "codex"}, Version: 2}
	ok := mongoWriteAccepted()
	permit := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, project), findTasksReply(repositoryCollection, repo))
	published := append(slices.Clone(permit), findTasksReply(ruleSetBindingCollection, bindings[0], bindings[1], bindings[2]),
		findTasksReply(ruleSetCollection, sets[1], sets[2]))
	replies := append(slices.Clone(published), findTasksReply(ruleSetCollection, sets[0], sets[1], sets[2]),
		findTasksReply(ruleOverrideCollection, override), ok)
	store, seen := mockTaskStore(t, replies...)

	got, err := store.ReadRuntimeRuleManagement(t.Context(), claimProject, "fixture-owner", scope.RepositoryID)

	if err != nil || len(got.PublishedRuleSets) != 3 || len(got.EditableRuleSets) != 3 || len(got.Bindings) != 1 ||
		got.Bindings[0].RepositoryID != repo.ID.Repo || got.Bindings[0].RuleSet != bindings[2].ID.Slug ||
		!got.CanEditOverrides || len(got.Overrides) != 1 || got.Overrides[0].Version != 2 ||
		got.Variables == nil || got.Variables.Revision != 4 || got.Variables.Variables["strict"] != true ||
		len(*seen) != len(replies) || (*seen)[8].CommandName != "commitTransaction" {
		t.Fatalf("rule management did not return the complete authorized view: %+v (%v), commands %d", got, err, len(*seen))
	}
	query := (*seen)[7].Command
	if query.Lookup("filter", "_id.repository").StringValue() != repo.ID.Repo ||
		query.Lookup("projection", "_id").AsInt64() != 1 || query.Lookup("projection", "version").AsInt64() != 1 ||
		query.Lookup("projection", "value").Type != 0 {
		t.Fatal("override directory did not limit its repository and payload")
	}
}

func TestMongoRuleManagementPlannerIsLimitedToCurrentChannelAndGrantedDraft(t *testing.T) {
	p, _, repo, sets, bindings := ruleCatalogFixture()
	_, grant, _ := ruleGrantFixture()
	draft := grant
	draft.ID.Resource, draft.ID.Target, draft.ID.Action = storage.RuleSetResource, sets[0].ID.Slug, storage.EditRuleDraft
	ok := mongoWriteAccepted()
	permit := append(ruleCatalogReader(p), findTasksReply(repositoryCollection, repo),
		findTasksReply(ruleSetBindingCollection, bindings[0], bindings[1], bindings[2]),
		findTasksReply(ruleSetCollection, sets[1], sets[2]))
	t.Run("MCP grants expose one editable draft and an override directory", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
		replies := append(slices.Clone(permit), findTasksReply(ruleGrantCollection, grant, draft),
			findTasksReply(ruleSetCollection, sets[0]), findTasksReply(ruleOverrideCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeRuleManagement(ctx, claimProject, "old-fixture-token", repo.ID.Repo)
		if err != nil || len(got.PublishedRuleSets) != 3 || len(got.EditableRuleSets) != 1 ||
			got.EditableRuleSets[0].RuleSet != sets[0].ID.Slug || got.EditableRuleSets[0].Release != 0 ||
			!got.CanEditOverrides || len(got.Bindings) != 0 || got.Variables != nil || len(*seen) != len(replies) {
			t.Fatalf("Planner view scope was wrong: %+v (%v)", got, err)
		}
		filter := (*seen)[7].Command.Lookup("filter").Document()
		if filter.Lookup("_id.channel").StringValue() != "mcp" || filter.Lookup("credential").StringValue() != grant.Credential ||
			!filter.Lookup("enabled").Boolean() || (*seen)[8].Command.Lookup("filter", "_id.slug", "$in").Type == 0 {
			t.Fatal("granted rule query was not confined to current credential and draft IDs")
		}
	})
	t.Run("REST without REST delegation sees only published rules", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelREST)
		replies := append(slices.Clone(permit), findTasksReply(ruleGrantCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeRuleManagement(ctx, claimProject, "old-fixture-token", repo.ID.Repo)
		if err != nil || got.CanEditOverrides || len(got.EditableRuleSets) != 0 || got.Variables != nil ||
			len(got.Overrides) != 0 || len(*seen) != len(replies) || (*seen)[7].Command.Lookup("filter", "_id.channel").StringValue() != "rest" {
			t.Fatalf("REST view saw an MCP draft or override: %+v (%v)", got, err)
		}
	})
	t.Run("out of scope returned grants fail closed", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelREST)
		replies := append(slices.Clone(permit), findTasksReply(ruleGrantCollection, draft), ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeRuleManagement(ctx, claimProject, "old-fixture-token", repo.ID.Repo)
		if err == nil || got.PublishedRuleSets != nil || got.EditableRuleSets != nil || len(*seen) != len(replies) ||
			(*seen)[8].CommandName != "abortTransaction" {
			t.Fatalf("mismatched grant exposed a partial view: %+v (%v)", got, err)
		}
	})
	t.Run("ungranted drafts fail closed", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
		replies := append(slices.Clone(permit), findTasksReply(ruleGrantCollection, draft),
			findTasksReply(ruleSetCollection, sets[2]), ok)
		store, seen := mockTaskStore(t, replies...)
		got, err := store.ReadRuntimeRuleManagement(ctx, claimProject, "old-fixture-token", repo.ID.Repo)
		if err == nil || got.EditableRuleSets != nil || len(*seen) != len(replies) ||
			(*seen)[len(replies)-1].CommandName != "abortTransaction" {
			t.Fatalf("ungranted draft exposed a partial view: %+v (%v)", got, err)
		}
	})
	t.Run("revoked project grant stops reads before database rule state", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelREST)
		replies := append(claimFenceReplies()[:2:2], reflectMongoValue(nil), bson.D{{Key: "ok", Value: 1}})
		store, seen := mockTaskStore(t, replies...)
		_, err := store.ReadRuntimeRuleManagement(ctx, claimProject, "old-fixture-token", repo.ID.Repo)
		assertClaimFault(t, err, "UNAUTHORIZED")
		if len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("revoked credential reached rule state")
		}
	})
}

func TestMongoRuleManagementRejectsInvalidScopeAndRows(t *testing.T) {
	p, _, repo, sets, _ := ruleCatalogFixture()
	emptyBindings := findTasksReply(ruleSetBindingCollection)
	noPublished := findTasksReply(ruleSetCollection)
	abort := mongoWriteAccepted()
	invalidVars := projectState{ID: p, RuleVars: &ruleVariableState{}}
	foreignOverride := ruleOverrideDocument{ID: ruleOverrideID{Scope: p, Repository: repo.ID.Repo,
		Path: "rules/review.md", Target: "codex"}, Version: 2}
	for _, tc := range []struct {
		name, repository, expected string
		replies                    []bson.D
	}{
		{name: "invalid scope", repository: "../other", expected: "Supply a valid project"},
		{name: "unknown repository", repository: repo.ID.Repo, expected: "not found",
			replies: append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}),
				findTasksReply(repositoryCollection), abort)},
		{name: "invalid variables", expected: "MongoDB could not complete the transaction",
			replies: append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, invalidVars),
				emptyBindings, noPublished, findTasksReply(ruleSetCollection, sets[0]), abort)},
		{name: "foreign override", expected: "MongoDB could not complete the transaction",
			replies: append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}),
				emptyBindings, noPublished, findTasksReply(ruleSetCollection, sets[0]),
				findTasksReply(ruleOverrideCollection, foreignOverride), abort)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, seen := mockTaskStore(t, tc.replies...)
			got, err := store.ReadRuntimeRuleManagement(t.Context(), claimProject, "fixture-owner", tc.repository)
			if err == nil || !strings.Contains(err.Error(), tc.expected) ||
				len(got.PublishedRuleSets) != 0 || len(got.EditableRuleSets) != 0 || len(*seen) != len(tc.replies) {
				t.Fatalf("unexpected invalid rule state response: %+v (%v); commands %d", got, err, len(*seen))
			}
			if len(*seen) != 0 && (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
				t.Fatal("invalid rule state did not abort the transaction")
			}
		})
	}
}
