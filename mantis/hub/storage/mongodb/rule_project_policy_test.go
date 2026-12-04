// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoRuleProjectVariablesVersionAndEvent(t *testing.T) {
	p := keyForProject(claimProject)
	owner := ownerReviewFence()[:2:2]
	ok := mongoWriteAccepted()
	const token = "fixture-owner"
	const raw = `{"strict":true,"retries":3}`
	expected := 0
	in := storage.ProjectRuleVariablesInput{Project: p.Project, Name: "Review workspace", ExpectedRevision: &expected}
	fence := projectState{ID: p, LeaseClock: claimTime, EventCursor: 4}
	writes := append(owner, reflectMongoValue(fence), ok)
	t.Run("first update advances revision and records event", func(t *testing.T) {
		replies := append(slices.Clone(writes), ok, ok, ok)
		store, seen := mockTaskStore(t, replies...)
		result, err := store.WriteRuntimeRuleVariables(t.Context(), claimProject, token, in, raw)
		if err != nil || result.Project != p.Project || result.Name != in.Name || result.Revision != 1 ||
			result.Variables["strict"] != true || len(*seen) != len(replies) || (*seen)[6].CommandName != "commitTransaction" {
			t.Fatalf("variable update did not commit: %+v (%v)", result, err)
		}
		update := mongoUpdateFields(t, (*seen)[3].Command)
		event := handoffReceiptFromInsert[eventDocument](t, (*seen)[5].Command)
		if update.Lookup("$set", "rule_variables", "json").StringValue() != raw || event.ID.Scope != p ||
			event.ID.Cursor != 5 || event.Value.Status != "variables" || event.Value.Kind != "project.rules_changed" ||
			(*seen)[3].Command.Lookup("txnNumber").AsInt64() != (*seen)[5].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("wrong atomic update or audit event: %+v", event)
		}
	})
	t.Run("older projects start with empty variables and their project ID", func(t *testing.T) {
		replies := append(owner, findTasksReply(projectCollection, fence), ok)
		store, _ := mockTaskStore(t, replies...)
		result, err := store.ReadRuntimeRuleVariables(t.Context(), claimProject, token)
		if err != nil || result.Name != p.Project || result.Revision != 0 || result.Variables == nil || len(result.Variables) != 0 {
			t.Fatalf("old project lost compatibility: %+v (%v)", result, err)
		}
	})
	t.Run("stale variable revision is rejected", func(t *testing.T) {
		newer := fence
		newer.RuleVars = &ruleVariableState{Name: in.Name, Raw: raw, Revision: 1}
		replies := append(owner, reflectMongoValue(newer), ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.WriteRuntimeRuleVariables(t.Context(), claimProject, token, in, raw)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != len(replies) || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("stale request updated project state")
		}
	})
	t.Run("event failure rolls back the variable update", func(t *testing.T) {
		fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		replies := append(slices.Clone(writes), ok, fail, ok)
		store, seen := mockTaskStore(t, replies...)
		result, err := store.WriteRuntimeRuleVariables(t.Context(), claimProject, token, in, raw)
		if err == nil || result.Revision != 0 || len(*seen) != len(replies) || (*seen)[6].CommandName != "abortTransaction" {
			t.Fatalf("variable revision escaped rollback: %+v (%v)", result, err)
		}
	})
	t.Run("inconsistent project state cannot be overwritten", func(t *testing.T) {
		for _, bad := range []projectState{
			{ID: projectID{Tenant: "foreign", Project: p.Project}, LeaseClock: claimTime},
			{ID: p, LeaseClock: claimTime, RuleVars: &ruleVariableState{Revision: -1}},
			{ID: p, LeaseClock: claimTime, RuleVars: &ruleVariableState{Revision: 1, Raw: "null"}},
		} {
			replies := append(owner, reflectMongoValue(bad), ok)
			store, seen := mockTaskStore(t, replies...)
			result, err := store.WriteRuntimeRuleVariables(t.Context(), claimProject, token, in, raw)
			if err == nil || result.Revision != 0 || len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
				t.Fatal("invalid project state was overwritten")
			}
		}
	})
	t.Run("only an Owner can read project variables", func(t *testing.T) {
		replies := append(claimFenceReplies()[:2:2], ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.ReadRuntimeRuleVariables(t.Context(), claimProject, "fixture-worker")
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != 3 || (*seen)[2].CommandName != "abortTransaction" {
			t.Fatal("ordinary Agent reached variable data")
		}
	})
	t.Run("rejects malformed input before opening a transaction", func(t *testing.T) {
		store, seen := mockTaskStore(t)
		bad := in
		bad.Project = "foreign"
		_, err := store.WriteRuntimeRuleVariables(t.Context(), claimProject, token, bad, raw)
		assertClaimFault(t, err, "VALIDATION")
		_, err = store.WriteRuntimeRuleVariables(t.Context(), claimProject, token, in, "null")
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 0 {
			t.Fatal("invalid variable update reached the database")
		}
	})
}

func TestMongoRuleProjectOverrideKeepsVersionAndExactRepository(t *testing.T) {
	p, _, repo, _, _ := ruleCatalogFixture()
	owner := ownerReviewFence()[:2:2]
	ok := mongoWriteAccepted()
	const token = "fixture-owner"
	version := 0
	in := storage.RuleOverrideInput{Project: p.Project, RepositoryID: repo.ID.Repo, LogicalPath: "rules/review.md", Target: "codex",
		MergeMode: "remove", ExpectedVersion: &version}
	query := storage.RuleOverrideQuery{Project: p.Project, RepositoryID: repo.ID.Repo, LogicalPath: in.LogicalPath, Target: in.Target}
	scope := append(owner, ownerReviewFence()[2], findTasksReply(repositoryCollection, repo))
	t.Run("remove mode creates an auditable override", func(t *testing.T) {
		replies := append(slices.Clone(scope), ok, ok, ok, ok)
		store, seen := mockTaskStore(t, replies...)
		out, err := store.WriteRuntimeRuleOverride(t.Context(), claimProject, token, in, false)
		if err != nil || out.Version != 1 || out.MergeMode != "remove" || len(*seen) != len(replies) || (*seen)[7].CommandName != "commitTransaction" {
			t.Fatalf("override was not committed: %+v (%v)", out, err)
		}
		row := handoffReceiptFromInsert[ruleOverrideDocument](t, (*seen)[4].Command)
		event := handoffReceiptFromInsert[eventDocument](t, (*seen)[6].Command)
		if row.ID.Scope != p || row.ID.Repository != in.RepositoryID || row.Author != "owner" ||
			event.Value.Status != query.LogicalPath || event.Value.Kind != "project.rules_changed" {
			t.Fatalf("override or audit has wrong coordinates: %+v %+v", row, event)
		}
		read := append(owner, findTasksReply(projectCollection, projectState{ID: p}),
			findTasksReply(repositoryCollection, repo), findTasksReply(ruleOverrideCollection, row), ok)
		peer, _ := mockTaskStore(t, read...)
		got, err := peer.ReadRuntimeRuleOverride(t.Context(), claimProject, token, query)
		if err != nil || got.RepositoryID != in.RepositoryID || got.ExpectedVersion == nil || *got.ExpectedVersion != 1 {
			t.Fatalf("override did not round trip current version: %+v (%v)", got, err)
		}
	})
	t.Run("duplicate or stale versions are conflicts", func(t *testing.T) {
		conflict := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}, {Key: "writeErrors", Value: bson.A{
			bson.D{{Key: "index", Value: 0}, {Key: "code", Value: 11000}, {Key: "errmsg", Value: "fixture duplicate"}},
		}}}
		for _, current := range []int{0, 2} {
			cmd := in
			cmd.ExpectedVersion = &current
			failed := conflict
			if current != 0 {
				failed = bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}}
			}
			store, seen := mockTaskStore(t, append(slices.Clone(scope), failed, ok)...)
			_, err := store.WriteRuntimeRuleOverride(t.Context(), claimProject, token, cmd, false)
			assertClaimFault(t, err, "VERSION_CONFLICT")
			if len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
				t.Fatal("conflicting update reached the audit event")
			}
		}
	})
	t.Run("update persists normalized template and expected version is used as a filter", func(t *testing.T) {
		prior := 1
		cmd := in
		cmd.ExpectedVersion, cmd.MergeMode, cmd.Body, cmd.RepositoryID = &prior, "replace", "Review {{ project.name }}.", ""
		replies := append(slices.Clone(scope[:3]), ok, ok, ok, ok)
		store, seen := mockTaskStore(t, replies...)
		result, err := store.WriteRuntimeRuleOverride(t.Context(), claimProject, token, cmd, true)
		if err != nil || result.Version != 2 || result.Template == nil || !*result.Template || len(*seen) != len(replies) {
			t.Fatalf("normalized override update failed: %+v (%v)", result, err)
		}
		updates, err := (*seen)[3].Command.Lookup("updates").Array().Values()
		if err != nil || updates[0].Document().Lookup("q", "version").AsInt64() != 1 {
			t.Fatal("override replacement did not check the prior version")
		}
	})
	t.Run("current repository must belong to the project", func(t *testing.T) {
		replies := append(slices.Clone(scope[:3]), findTasksReply(repositoryCollection), ok)
		store, seen := mockTaskStore(t, replies...)
		_, err := store.WriteRuntimeRuleOverride(t.Context(), claimProject, token, in, false)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != len(replies) || (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
			t.Fatal("unknown repository reached override write")
		}
	})
	t.Run("not found and foreign overrides are distinguished", func(t *testing.T) {
		base := append(owner, findTasksReply(projectCollection, projectState{ID: p}), findTasksReply(repositoryCollection, repo))
		missing, _ := mockTaskStore(t, append(slices.Clone(base), findTasksReply(ruleOverrideCollection), ok)...)
		_, err := missing.ReadRuntimeRuleOverride(t.Context(), claimProject, token, query)
		assertClaimFault(t, err, "NOT_FOUND")
		foreign := ruleOverrideDocument{ID: ruleOverrideID{Scope: projectID{Tenant: "foreign", Project: p.Project}}, Version: 1}
		peer, seen := mockTaskStore(t, append(slices.Clone(base), findTasksReply(ruleOverrideCollection, foreign), ok)...)
		got, err := peer.ReadRuntimeRuleOverride(t.Context(), claimProject, token, query)
		if err == nil || got.Version != 0 || len(*seen) != 6 || (*seen)[5].CommandName != "abortTransaction" {
			t.Fatal("foreign override was exposed to this project")
		}
	})
}
