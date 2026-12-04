// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func ruleGrantFixture() (storage.RuleGrantInput, ruleGrantDocument, []bson.D) {
	_, agent, _, p, current := primaryCredentialFixture()
	in := storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{AgentID: agent.ID.Actor, Project: p.ID.Project},
		Resource: storage.ProjectRuleResource, ResourceID: p.ID.Project, Action: storage.EditRuleOverride,
		Channel: storage.CredentialChannelMCP, Enabled: new(true), ExpectedVersion: new(int64(0))}
	row := ruleGrantDocument{ID: ruleGrantID{Agent: grantID{Tenant: p.ID.Tenant, Project: p.ID.Project, Actor: agent.ID.Actor},
		Resource: in.Resource, Target: in.ResourceID, Action: in.Action, Channel: in.Channel},
		Credential: current.ID.Digest, Enabled: true, Version: 1}
	grant := managedGrant{ID: row.ID.Agent, Version: 3, CredentialEpoch: current.Authority.GrantEpoch, Active: true, Scope: "write"}
	fences := append(managedAgentReplies(agent), reflectMongoValue(grant), reflectMongoValue(p), findTasksReply(credentialCollection, current))
	return in, row, fences
}

func TestMongoRuleGrantBindsLatestPrimaryAndAuditsRevocation(t *testing.T) {
	in, row, fences := ruleGrantFixture()
	ok := mongoWriteAccepted()
	t.Run("first grant binds the current primary", func(t *testing.T) {
		replies := append(slices.Clone(fences), ok, ok, ok, ok)
		peer, seen := mockTaskStore(t, replies...)
		result, err := peer.WriteRuntimeRuleGrant(t.Context(), row.ID.Agent.Tenant, "fixture-owner", in)
		if err != nil || !result.Enabled || result.Version != 1 || len(*seen) != len(replies) ||
			(*seen)[9].CommandName != "commitTransaction" {
			t.Fatalf("grant did not commit: %+v (%v)", result, err)
		}
		stored := handoffReceiptFromInsert[ruleGrantDocument](t, (*seen)[6].Command)
		event := handoffReceiptFromInsert[eventDocument](t, (*seen)[8].Command)
		if stored != row || event.Value.Kind != "rule.grant_changed" || event.ID.Scope.Project != in.Project ||
			(*seen)[6].Command.Lookup("txnNumber").AsInt64() != (*seen)[8].Command.Lookup("txnNumber").AsInt64() {
			t.Fatal("grant omitted the current primary, exact channel or atomic audit")
		}
	})
	t.Run("revocation compares the previous version", func(t *testing.T) {
		revoke := in
		revoke.Enabled, revoke.ExpectedVersion = new(false), new(int64(1))
		errReply := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}}
		peer, seen := mockTaskStore(t, append(slices.Clone(fences), errReply, ok)...)
		_, err := peer.WriteRuntimeRuleGrant(t.Context(), row.ID.Agent.Tenant, "fixture-owner", revoke)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != 8 || (*seen)[7].CommandName != "abortTransaction" {
			t.Fatal("stale grant mutation reached auditing")
		}
		peer, seen = mockTaskStore(t, append(slices.Clone(fences), ok, ok, ok, ok)...)
		result, err := peer.WriteRuntimeRuleGrant(t.Context(), row.ID.Agent.Tenant, "fixture-owner", revoke)
		if err != nil || result.Enabled || result.Version != 2 || len(*seen) != 10 {
			t.Fatalf("grant revocation failed: %+v (%v)", result, err)
		}
		updates, _ := (*seen)[6].Command.Lookup("updates").Array().Values()
		update := updates[0].Document()
		if update.Lookup("q", "version").AsInt64() != 1 || update.Lookup("q", "credential").StringValue() != row.Credential ||
			update.Lookup("u", "enabled").Boolean() {
			t.Fatal("revocation did not update the exact credential version")
		}
	})
}

func TestMongoRuleGrantDelegatesDraftAndOverrideOnlyOnSelectedChannel(t *testing.T) {
	_, grant, _ := ruleGrantFixture()
	set, file, prior := ruleDraftFixture()
	draft := grant
	draft.ID.Resource, draft.ID.Target, draft.ID.Action = storage.RuleSetResource, set.ID.Slug, storage.EditRuleDraft
	p := keyForProject(claimProject)
	ok := mongoWriteAccepted()
	mcp := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
	rest := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelREST)
	const token = "old-fixture-token"
	identity := claimFenceReplies()[:3:3]
	t.Run("delegated edit commits draft and audit together", func(t *testing.T) {
		replies := append(identity, reflectMongoValue(draft), reflectMongoValue(set), findTasksReply(ruleFileCollection, prior),
			ok, claimFenceReplies()[3], ok, ok, ok)
		peer, seen := mockTaskStore(t, replies...)
		out, err := peer.WriteRuntimeRuleFile(mcp, p.Tenant, token, file, prior.ID.File.Selector, false)
		if err != nil || out.Author != draft.ID.Agent.Actor || out.Version != 2 || len(*seen) != len(replies) ||
			(*seen)[10].CommandName != "commitTransaction" {
			t.Fatalf("delegated draft edit failed: %+v (%v)", out, err)
		}
		query := (*seen)[3].Command.Lookup("query").Document()
		event := handoffReceiptFromInsert[eventDocument](t, (*seen)[9].Command)
		if query.Lookup("credential").StringValue() != draft.Credential || query.Lookup("_id", "channel").StringValue() != "mcp" ||
			!query.Lookup("enabled").Boolean() || event.Value.Kind != "rule.draft_changed" || event.ID.Scope != p ||
			(*seen)[3].Command.Lookup("txnNumber").AsInt64() != (*seen)[9].Command.Lookup("txnNumber").AsInt64() {
			t.Fatal("edit did not fence current authority in its audit transaction")
		}
	})
	t.Run("wrong channel or revoked grant blocks the draft", func(t *testing.T) {
		for _, channel := range []string{storage.CredentialChannelREST, storage.CredentialChannelMCP} {
			replies := append(identity, reflectMongoValue(nil), ok)
			store, seen := mockTaskStore(t, replies...)
			_, err := store.WriteRuntimeRuleFile(storage.WithCredentialRequestChannel(t.Context(), channel), p.Tenant, token, file, prior.ID.File.Selector, false)
			assertClaimFault(t, err, "FORBIDDEN")
			if len(*seen) != 5 || (*seen)[3].Command.Lookup("query", "_id", "channel").StringValue() != channel ||
				(*seen)[4].CommandName != "abortTransaction" {
				t.Fatal("wrong or revoked grant passed draft authorization")
			}
		}
	})
	t.Run("explicit delegation allows unbound task rules as a draft only", func(t *testing.T) {
		drafts := set
		drafts.Global = false
		replies := append(identity, reflectMongoValue(draft), findTasksReply(ruleSetCollection, drafts),
			findTasksReply(ruleSetCollection, drafts), findTasksReply(ruleFileCollection, prior), ok)
		peer, seen := mockTaskStore(t, replies...)
		query := storage.RuleSetQuery{RuleSet: set.ID.Slug, Draft: true}
		out, err := peer.ReadRuntimeRuleSet(mcp, p.Tenant, token, query)
		if err != nil || !out.Draft || len(out.Files) != 1 || out.DraftDigest == "" || len(*seen) != len(replies) {
			t.Fatalf("delegated draft read was rejected: %+v (%v)", out, err)
		}
	})
	t.Run("override permission cannot be used outside its project", func(t *testing.T) {
		cmd := storage.RuleOverrideInput{Project: p.Project, LogicalPath: "rules/note.md", Target: "all",
			MergeMode: "replace", Body: "Require review", ExpectedVersion: new(0)}
		replies := append(identity, reflectMongoValue(grant), claimFenceReplies()[3], ok, ok, ok, ok)
		store, seen := mockTaskStore(t, replies...)
		result, err := store.WriteRuntimeRuleOverride(mcp, claimProject, token, cmd, false)
		if err != nil || result.Version != 1 || len(*seen) != len(replies) || (*seen)[8].CommandName != "commitTransaction" {
			t.Fatalf("delegated override did not commit: %+v (%v)", result, err)
		}
		outside := storage.ProjectKey{Tenant: p.Tenant, Project: "foreign"}
		cmd.Project = outside.Project
		store, seen = mockTaskStore(t, append(identity, ok)...)
		_, err = store.WriteRuntimeRuleOverride(rest, outside, token, cmd, false)
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != 4 || (*seen)[3].CommandName != "abortTransaction" {
			t.Fatal("foreign project reached the privileged operation")
		}
	})
}

func TestMongoRuleGrantDiscoveryAndOwnerListing(t *testing.T) {
	in, row, fences := ruleGrantFixture()
	ok := mongoWriteAccepted()
	tenant := row.ID.Agent.Tenant
	t.Run("MCP only advertises actions granted to this credential", func(t *testing.T) {
		replies := append(claimFenceReplies()[:3:3], findTasksReply(ruleGrantCollection, row), ok)
		peer, seen := mockTaskStore(t, replies...)
		actor, draft, override, err := peer.ReadRuntimeRuleGrantsForDiscovery(t.Context(), tenant, "old-fixture-token")
		if err != nil || actor.ID != in.AgentID || draft || !override || len(*seen) != 5 {
			t.Fatalf("unexpected MCP tool discovery: actor=%+v draft=%t override=%t %v", actor, draft, override, err)
		}
		query := (*seen)[3].Command.Lookup("filter").Document()
		if query.Lookup("credential").StringValue() != row.Credential || query.Lookup("_id.channel").StringValue() != "mcp" ||
			!query.Lookup("enabled").Boolean() {
			t.Fatal("discovery used the wrong credential or channel")
		}
		for _, tc := range []struct {
			name string
			rows []any
		}{
			{"old overlapping credential", nil},
			{"foreign row returned by database", []any{ruleGrantDocument{ID: row.ID, Credential: "foreign", Enabled: true, Version: 1}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				peer, _ := mockTaskStore(t, append(claimFenceReplies()[:3:3], findTasksReply(ruleGrantCollection, tc.rows...), ok)...)
				_, draft, override, err := peer.ReadRuntimeRuleGrantsForDiscovery(t.Context(), tenant, "old-fixture-token")
				if draft || override || ((len(tc.rows) > 0) != (err != nil)) {
					t.Fatalf("wrong or stale credential exposed tool discovery: %t %t (%v)", draft, override, err)
				}
			})
		}
	})
	t.Run("Owner listing includes masked disabled entries", func(t *testing.T) {
		disabled := row
		disabled.Enabled, disabled.Version = false, 2
		replies := append(slices.Clone(fences[:3]), fences[5], findTasksReply(ruleGrantCollection, disabled), ok)
		peer, seen := mockTaskStore(t, replies...)
		got, err := peer.ListRuntimeRuleGrants(t.Context(), tenant, "fixture-owner", in.RuleGrantActor)
		if err != nil || len(got) != 1 || got[0] != disabled.public() || len(*seen) != len(replies) {
			t.Fatalf("management list lost disabled grants: %+v (%v)", got, err)
		}
	})
}

func TestMongoRuleGrantRejectsExpiredCredentialAndInvalidTarget(t *testing.T) {
	in, row, fences := ruleGrantFixture()
	_, _, _, project, expired := primaryCredentialFixture()
	expired.Expires = project.LeaseClock
	badProject := project
	badProject.ID.Project = "foreign"
	ok := mongoWriteAccepted()
	tenant := row.ID.Agent.Tenant
	const owner = "fixture-owner"
	ifInvalid := in
	ifInvalid.Channel = "both"
	draft := in
	draft.Resource, draft.ResourceID, draft.Action = storage.RuleSetResource, "draft-set", storage.EditRuleDraft
	set, _, _ := ruleDraftFixture()
	set.ID.Slug = draft.ResourceID
	duplicate := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}, {Key: "writeErrors", Value: bson.A{
		bson.D{{Key: "index", Value: 0}, {Key: "code", Value: 11000}, {Key: "errmsg", Value: "fixture duplicate"}},
	}}}
	for _, tc := range []struct {
		name, code string
		input      storage.RuleGrantInput
		replies    []bson.D
	}{
		{"invalid channel", "VALIDATION", ifInvalid, nil},
		{"expired primary", "CONFLICT", in, append(slices.Clone(fences[:5]), findTasksReply(credentialCollection, expired), ok)},
		{"current primary missing", "CONFLICT", in, append(slices.Clone(fences[:5]), findTasksReply(credentialCollection), ok)},
		{"foreign fenced project", "", in, append(slices.Clone(fences[:4]), reflectMongoValue(badProject), fences[5], ok)},
		{"permission project fence failed", "NOT_FOUND", in, append(slices.Clone(fences[:4]), reflectMongoValue(nil), ok)},
		{"unknown draft set", "NOT_FOUND", draft, append(slices.Clone(fences), findTasksReply(ruleSetCollection), ok)},
		{"duplicate draft grant", "VERSION_CONFLICT", draft, append(slices.Clone(fences), findTasksReply(ruleSetCollection, set), duplicate, ok)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer, seen := mockTaskStore(t, tc.replies...)
			got, err := peer.WriteRuntimeRuleGrant(t.Context(), tenant, owner, tc.input)
			if err == nil || got.Version != 0 || len(*seen) != len(tc.replies) ||
				(len(*seen) != 0 && (*seen)[len(*seen)-1].CommandName != "abortTransaction") {
				t.Fatalf("invalid grant was stored: %+v (%v), commands=%d", got, err, len(*seen))
			}
			if tc.code != "" {
				assertClaimFault(t, err, tc.code)
			}
		})
	}
	t.Run("unpublished set can be delegated for editing", func(t *testing.T) {
		replies := append(slices.Clone(fences), findTasksReply(ruleSetCollection, set), ok, ok, ok, ok)
		peer, seen := mockTaskStore(t, replies...)
		got, err := peer.WriteRuntimeRuleGrant(t.Context(), tenant, owner, draft)
		if err != nil || !got.Enabled || got.ResourceID != draft.ResourceID || len(*seen) != len(replies) {
			t.Fatalf("unpublished draft was not delegable: %+v (%v)", got, err)
		}
	})
}
