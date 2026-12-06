// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func reflectMongoValue(value any) bson.D {
	return bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: value}}
}

func credentialFixture() (storage.RuntimeCredentialChange, managedAgent, managedGrant, projectState) {
	in := storage.RuntimeCredentialChange{Tenant: claimProject.Tenant, AgentID: "agent", Project: "review",
		OwnerCredential: "fixture-owner", NewCredential: "new-bearer-fixture-for-issue", RequestID: "issue-1",
		Label: "Agent review", Channel: storage.CredentialChannelMCP, Lifetime: time.Hour}
	agent := managedAgent{ID: agentID{Tenant: in.Tenant, Actor: in.AgentID}, Home: claimProject.Project, Name: "Agent", Active: true, Generation: 4}
	grant := managedGrant{ID: grantID{Tenant: in.Tenant, Actor: in.AgentID, Project: in.Project},
		Scope: "read", Reviewer: true, Active: true, Version: 3, CredentialEpoch: 2}
	project := projectState{ID: projectID{Tenant: in.Tenant, Project: in.Project}, EventCursor: 7, LeaseClock: claimTime}
	return in, agent, grant, project
}

func managedAgentReplies(agent managedAgent) []bson.D {
	return append(ownerReviewFence()[:2:2], reflectMongoValue(agent))
}

func managedAgentReceiptSnapshot(agent managedAgent) []bson.D {
	return []bson.D{
		findTasksReply(credentialCollection, credentialAuthority{Actor: "owner", Channel: "both"}),
		findTasksReply(agentCollection, bson.M{"owner": true}),
		findTasksReply(agentCollection, agent),
	}
}

func TestMongoIndependentCredentialReceiptOnlyReplaysWhileActive(t *testing.T) {
	in, agent, grant, project := credentialFixture()
	ok := mongoWriteAccepted()
	auth := append(managedAgentReplies(agent), reflectMongoValue(grant), reflectMongoValue(project))
	first := append(auth[:5:5], findTasksReply(receiptCollection), ok, ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, first...)
	got, err := store.IssueRuntimeCredential(t.Context(), in)
	if err != nil || got.Token != in.NewCredential || got.Actor.Project != in.Project || !got.Actor.Reviewer ||
		got.Generation != 5 || got.TokenID == "" || !got.Expires.Equal(claimTime.Add(time.Hour)) {
		t.Fatalf("unexpected credential issuance: %+v (%v)", got.RuntimeCredentialMetadata, err)
	}
	saved := handoffReceiptFromInsert[credentialDocument](t, (*seen)[7].Command)
	event := handoffReceiptFromInsert[eventDocument](t, (*seen)[9].Command)
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[10].Command)
	if saved.ID.Digest != digestCredential(in.NewCredential) || !saved.Independent || saved.TokenID != got.TokenID ||
		saved.Authority.GrantEpoch != grant.CredentialEpoch || saved.Authority.Channel != in.Channel ||
		receipt.ID.Scope != (projectID{Tenant: in.Tenant, Project: agent.Home}) || event.ID.Scope != project.ID ||
		event.Value.Kind != "agent_credential_issued" || (*seen)[11].CommandName != "commitTransaction" ||
		bytes.Contains((*seen)[7].Command, []byte(in.NewCredential)) || bytes.Contains(receipt.Body, []byte(in.NewCredential)) ||
		bytes.Contains((*seen)[9].Command, []byte(in.NewCredential)) {
		t.Fatal("issuance did not preserve scope, generation, encryption and audit")
	}
	wantTransaction := (*seen)[0].Command.Lookup("txnNumber").AsInt64()
	for i := 6; i <= 11; i++ {
		if (*seen)[i].Command.Lookup("txnNumber").AsInt64() != wantTransaction {
			t.Fatal("credential, event and receipt were not written in the same transaction")
		}
	}
	replaying := in
	replaying.NewCredential = "different-proposed-bearer-fixture"
	prior := append(auth[:5:5], findTasksReply(receiptCollection, receipt))
	store, seen = mockTaskStore(t, append(prior[:6:6], findTasksReply(credentialCollection, bson.M{"_id": saved.ID}), ok)...)
	replay, err := store.IssueRuntimeCredential(t.Context(), replaying)
	if err != nil || replay != got || (*seen)[7].CommandName != "commitTransaction" {
		t.Fatalf("issued credential did not replay without a new generation: %v", err)
	}
	filter := (*seen)[6].Command.Lookup("filter").Document()
	if !filter.Lookup("active").Boolean() || filter.Lookup("grant_epoch").AsInt64() != grant.CredentialEpoch ||
		!filter.Lookup("expires_at", "$gt").Time().Equal(claimTime) {
		t.Fatal("receipt recovery did not revalidate the active credential and epoch")
	}
	store, _ = mockTaskStore(t, append(prior[:6:6], findTasksReply(credentialCollection), ok)...)
	replay, err = store.IssueRuntimeCredential(t.Context(), replaying)
	assertClaimFault(t, err, "CONFLICT")
	if replay.Token != "" {
		t.Fatal("revoked receipt revealed an old bearer")
	}
	replaying.Label = "another intent"
	store, seen = mockTaskStore(t, append(prior[:6:6], ok)...)
	_, err = store.IssueRuntimeCredential(t.Context(), replaying)
	assertClaimFault(t, err, "CONFLICT")
	if (*seen)[6].CommandName != "abortTransaction" {
		t.Fatal("request ID accepted different issuance input")
	}
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected unknown commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	rejected := append(first[:11:11], unknown, ok)
	readback := append(managedAgentReceiptSnapshot(agent), findTasksReply(grantCollection, grant),
		findTasksReply(projectCollection, project), findTasksReply(receiptCollection), ok)
	store, seen = mockTaskStore(t, append(rejected, readback...)...)
	got, err = store.IssueRuntimeCredential(t.Context(), in)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	assertReadOnlyWorkerReceiptLookup(t, *seen, 12)
	if got.Token != "" {
		t.Fatal("unknown commit returned an unconfirmed bearer")
	}
}

func TestMongoCredentialCatalogReadsLegacyGenerationAndRevokesExactToken(t *testing.T) {
	in, agent, grant, project := credentialFixture()
	legacy := credentialDocument{ID: credentialID{Tenant: in.Tenant, Digest: digestCredential("legacy-fixture")},
		Authority: credentialAuthority{Actor: in.AgentID, Project: agent.Home, Channel: storage.CredentialChannelBoth},
		Expires:   claimTime.Add(time.Hour), Active: true}
	current := credentialDocument{ID: credentialID{Tenant: in.Tenant, Digest: digestCredential("other-fixture")},
		Authority: credentialAuthority{Actor: in.AgentID, Project: in.Project, Channel: in.Channel, GrantEpoch: grant.CredentialEpoch},
		TokenID:   "token-current", Generation: 3, Active: true, Independent: true, Expires: legacy.Expires}
	home := project
	home.ID.Project = agent.Home
	older := agent
	older.Generation, older.Home = 0, ""
	ok := mongoWriteAccepted()
	store, seen := mockTaskStore(t, append(managedAgentReplies(older), findTasksReply(credentialCollection, legacy), reflectMongoValue(home),
		findTasksReply(credentialCollection, current, legacy), ok)...)
	rows, err := store.ListRuntimeCredentials(t.Context(), in, 4)
	if err != nil || len(rows) != 2 || rows[0].TokenID != current.TokenID || rows[1].TokenID != in.AgentID ||
		rows[1].Generation != 1 || rows[1].State != "active" {
		t.Fatalf("credential metadata page lost the legacy or current token: %+v (%v)", rows, err)
	}
	if (*seen)[5].Command.Lookup("limit").AsInt64() != storage.AgentCredentialPageSize+1 {
		t.Fatal("credential list did not pin its page bound")
	}
	in.TokenID, in.Project, in.RequestID = current.TokenID, "", "revoke-1"
	before := append(managedAgentReplies(agent), findTasksReply(receiptCollection),
		findTasksReply(credentialCollection, current), reflectMongoValue(project))
	store, seen = mockTaskStore(t, append(before, ok, ok, ok, ok, ok)...)
	if err := store.RevokeRuntimeCredential(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	change := mongoUpdateFields(t, (*seen)[6].Command)
	event := handoffReceiptFromInsert[eventDocument](t, (*seen)[8].Command)
	updates, _ := (*seen)[6].Command.Lookup("updates").Array().Values()
	if change.Lookup("$set", "active").Boolean() || !change.Lookup("$set", "revoked_at").Time().Equal(claimTime) ||
		updates[0].Document().Lookup("q", "_id", "digest").StringValue() != current.ID.Digest ||
		event.Value.Kind != "agent_credential_revoked" || event.ID.Scope != project.ID {
		t.Fatal("individual revocation touched the wrong credential or event scope")
	}
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[9].Command)
	if receipt.ID.Scope.Project != agent.Home || receipt.ID.Principal != "@owner" ||
		receipt.ID.Kind != storage.CredentialRevocationKind || receipt.ID.Request != in.RequestID || string(receipt.Body) != "{}" {
		t.Fatalf("unexpected revocation acknowledgment: %+v", receipt.ID)
	}
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected lost commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	rejected := append(before, ok, ok, ok, ok, unknown, ok)
	readback := append(managedAgentReceiptSnapshot(agent), findTasksReply(receiptCollection), ok)
	store, seen = mockTaskStore(t, append(rejected, readback...)...)
	assertClaimFault(t, store.RevokeRuntimeCredential(t.Context(), in), "COMMIT_UNKNOWN")
	want := []string{"abortTransaction", "find", "find", "find", "find", "abortTransaction"}
	commands := (*seen)[11:]
	if len(commands) != len(want) {
		t.Fatalf("expected %d recovery commands, got %d", len(want), len(commands))
	}
	for i, command := range commands {
		if command.CommandName != want[i] {
			t.Fatalf("unexpected revocation recovery command %d: %s", i, command.CommandName)
		}
	}
	store, seen = mockTaskStore(t, append(managedAgentReplies(agent), findTasksReply(receiptCollection, receipt), ok)...)
	if err := store.RevokeRuntimeCredential(t.Context(), in); err != nil || (*seen)[4].CommandName != "commitTransaction" {
		t.Fatalf("repeated revoke created further side effects: %v", err)
	}
	store, _ = mockTaskStore(t, append(managedAgentReplies(agent), findTasksReply(receiptCollection, receipt), ok)...)
	in.TokenID = in.AgentID
	assertClaimFault(t, store.RevokeRuntimeCredential(t.Context(), in), "CONFLICT")
}

func TestMongoGrantRevokedTokensRemainStaleAfterRegrant(t *testing.T) {
	in, agent, grant, project := credentialFixture()
	in.RequestID = "revoke-review-grant"
	ok := mongoWriteAccepted()
	fences := append(managedAgentReplies(agent), findTasksReply(receiptCollection), reflectMongoValue(grant), reflectMongoValue(project))
	store, seen := mockTaskStore(t, append(fences[:6:6], ok, ok, ok, ok, ok, ok, ok)...)
	revoked, err := store.PutRuntimeProjectGrant(t.Context(), in, storage.AgentProjectGrant{}, grant.Version)
	if err != nil || revoked.Enabled || revoked.Version != grant.Version+1 || revoked.Primary {
		t.Fatalf("project grant was not revoked: %+v (%v)", revoked, err)
	}
	updates, err := (*seen)[6].Command.Lookup("updates").Array().Values()
	if err != nil || len(updates) != 1 {
		t.Fatal("missing project-scoped revocation update")
	}
	filter := updates[0].Document().Lookup("q").Document()
	set := mongoUpdateFields(t, (*seen)[7].Command).Lookup("$set").Document()
	if filter.Lookup("project").StringValue() != grant.ID.Project || filter.Lookup("actor").StringValue() != grant.ID.Actor ||
		filter.Lookup("_id.tenant").StringValue() != grant.ID.Tenant || set.Lookup("credential_epoch").AsInt64() != grant.CredentialEpoch+1 {
		t.Fatal("grant revoke did not isolate the target project or advance the credential epoch")
	}
	refUpdates, err := (*seen)[8].Command.Lookup("updates").Array().Values()
	if err != nil || len(refUpdates) != 1 || (*seen)[8].Command.Lookup("update").StringValue() != repositoryRefPolicyCollection {
		t.Fatal("missing repository policy update")
	}
	refFilter := refUpdates[0].Document().Lookup("q").Document()
	refChange := mongoUpdateFields(t, (*seen)[8].Command)
	if refFilter.Lookup("_id.tenant").StringValue() != grant.ID.Tenant ||
		refFilter.Lookup("_id.project").StringValue() != grant.ID.Project ||
		refFilter.Lookup("grants.agent").StringValue() != grant.ID.Actor ||
		refChange.Lookup("$pull", "grants", "agent").StringValue() != grant.ID.Actor ||
		refChange.Lookup("$inc", "version").AsInt64() != 1 {
		t.Fatal("ref update did not fence only the targeted branch grants")
	}
	event := handoffReceiptFromInsert[eventDocument](t, (*seen)[10].Command)
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[11].Command)
	if receipt.ID.Scope != project.ID || receipt.ID.Kind != storage.ProjectGrantKind || receipt.ID.Request != in.RequestID ||
		event.Value.Kind != "agent_project_grant_revoked" || (*seen)[12].CommandName != "commitTransaction" {
		t.Fatal("grant revocation did not save the original result with its audit event")
	}
	for _, i := range []int{6, 7, 8, 10, 11, 12} {
		if (*seen)[i].Command.Lookup("txnNumber").AsInt64() != (*seen)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatal("revocation, audit and receipt were not in the same transaction")
		}
	}
	older := in
	in.RequestID = "reinstate-review-grant"
	grant.Active, grant.Version, grant.CredentialEpoch = false, revoked.Version, grant.CredentialEpoch+1
	fences = append(managedAgentReplies(agent), findTasksReply(receiptCollection), reflectMongoValue(grant), reflectMongoValue(project))
	store, seen = mockTaskStore(t, append(fences[:6:6], ok, ok, ok, ok, ok, ok)...)
	active, err := store.PutRuntimeProjectGrant(t.Context(), in, storage.AgentProjectGrant{Scope: "read", Reviewer: true, Enabled: true}, revoked.Version)
	if err != nil || !active.Enabled || active.Version != revoked.Version+1 ||
		mongoUpdateFields(t, (*seen)[6].Command).Lookup("$set", "credential_epoch").AsInt64() != grant.CredentialEpoch {
		t.Fatalf("regrant did not preserve the new epoch: %+v (%v)", active, err)
	}
	store, seen = mockTaskStore(t, append(managedAgentReplies(agent), findTasksReply(receiptCollection, receipt), ok)...)
	if replay, err := store.PutRuntimeProjectGrant(t.Context(), older, storage.AgentProjectGrant{}, revoked.Version-1); err != nil ||
		replay != revoked || (*seen)[4].CommandName != "commitTransaction" {
		t.Fatalf("replaying the old revocation applied it again: %+v (%v)", replay, err)
	}
	grant.Active = true
	lookupReplies := []bson.D{
		findTasksReply(credentialCollection, credentialAuthority{Actor: in.AgentID, Project: in.Project, Channel: "both", GrantEpoch: grant.CredentialEpoch - 1}),
		findTasksReply(agentCollection, bson.M{"name": agent.Name}),
		findTasksReply(grantCollection, grant), ok,
	}
	store, _ = mockTaskStore(t, lookupReplies...)
	_, err = store.AuthenticateRuntime(t.Context(), in.Tenant, "old-review-fixture")
	assertClaimFault(t, err, "UNAUTHORIZED")

	lookupReplies[0] = findTasksReply(credentialCollection, credentialAuthority{Actor: in.AgentID, Project: agent.Home, Channel: "both", GrantEpoch: 1})
	lookupReplies[2] = findTasksReply(grantCollection, bson.M{"scope": "write", "credential_epoch": 1})
	store, _ = mockTaskStore(t, lookupReplies...)
	actor, err := store.AuthenticateRuntime(t.Context(), in.Tenant, "valid-execution-fixture")
	if err != nil || actor.Project != agent.Home || actor.Reviewer {
		t.Fatalf("revoking the second project affected the execution project: %+v (%v)", actor, err)
	}
}

func primaryCredentialFixture() (storage.RuntimeCredentialChange, managedAgent, managedGrant, projectState, credentialDocument) {
	in, agent, grant, project := credentialFixture()
	in.Project, in.Channel = agent.Home, ""
	grant.ID.Project, grant.Scope, grant.Reviewer, grant.CredentialEpoch = agent.Home, "write", false, 1
	project.ID.Project = agent.Home
	current := credentialDocument{ID: credentialID{Tenant: in.Tenant, Digest: digestCredential("old-fixture-token")},
		Authority: credentialAuthority{Actor: in.AgentID, Project: agent.Home, Channel: "both", GrantEpoch: 1},
		TokenID:   "primary-old", Generation: agent.Generation, Expires: claimTime.Add(time.Minute), Active: true}
	return in, agent, grant, project, current
}

func TestMongoPrimaryCredentialRotationKeepsAtMostOnePredecessor(t *testing.T) {
	in, agent, grant, project, current := primaryCredentialFixture()
	in.Grace = 10 * time.Minute
	ok := mongoWriteAccepted()
	base := append(managedAgentReplies(agent), reflectMongoValue(grant), reflectMongoValue(project),
		findTasksReply(credentialCollection, current))
	replies := append(base[:6:6], findTasksReply(receiptCollection), ok, ok, ok, ok, ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)
	out, err := store.RotateRuntimeAgent(t.Context(), in)
	if err != nil || out.Token != in.NewCredential || out.Generation != current.Generation+1 || out.PreviousExpiresAt == nil ||
		!out.PreviousExpiresAt.Equal(current.Expires) {
		t.Fatalf("rotation did not bound grace by the former expiry: %+v (%v)", out.RuntimeCredentialMetadata, err)
	}
	writes, err := (*seen)[7].Command.Lookup("updates").Array().Values()
	if err != nil || len(writes) != 1 {
		t.Fatal("missing previous primary revocation")
	}
	filter := writes[0].Document().Lookup("q").Document()
	stored := handoffReceiptFromInsert[credentialDocument](t, (*seen)[10].Command)
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[14].Command)
	if filter.Lookup("independent", "$ne").Boolean() != true || filter.Lookup("_id", "$ne", "digest").StringValue() != current.ID.Digest ||
		stored.Independent || stored.Authority.Channel != "both" || bytes.Contains(receipt.Body, []byte(in.NewCredential)) ||
		(*seen)[15].CommandName != "commitTransaction" {
		t.Fatal("rotation affected independent tokens or exposed an unencrypted bearer")
	}
	transfer := (*seen)[11].Command
	if transfer.Lookup("update").StringValue() != ruleGrantCollection ||
		mongoUpdateFields(t, transfer).Lookup("$set", "credential").StringValue() != stored.ID.Digest {
		t.Fatal("rotation did not migrate the scoped grant to the new primary")
	}
	updates, err := transfer.Lookup("updates").Array().Values()
	if err != nil || len(updates) != 1 || updates[0].Document().Lookup("q", "credential").StringValue() != current.ID.Digest ||
		transfer.Lookup("txnNumber").AsInt64() != (*seen)[10].Command.Lookup("txnNumber").AsInt64() {
		t.Fatal("rotation did not transfer the exact former primary's grants in its transaction")
	}
	agent.Generation++
	base = append(managedAgentReplies(agent), reflectMongoValue(grant), reflectMongoValue(project),
		findTasksReply(credentialCollection, stored), findTasksReply(receiptCollection, receipt), ok)
	store, seen = mockTaskStore(t, base...)
	in.NewCredential = "another-proposed-rotation-fixture"
	again, err := store.RotateRuntimeAgent(t.Context(), in)
	if err != nil || again.Token != out.Token || again.TokenID != out.TokenID || (*seen)[7].CommandName != "commitTransaction" {
		t.Fatalf("rotation replay created another primary credential: %v", err)
	}
}

func TestMongoPrimaryCredentialRenewalIsMonotonicAndReplayable(t *testing.T) {
	in, agent, grant, project, current := primaryCredentialFixture()
	ok := mongoWriteAccepted()
	base := append(managedAgentReplies(agent), reflectMongoValue(grant), reflectMongoValue(project),
		findTasksReply(credentialCollection, current))
	replies := append(base[:6:6], findTasksReply(receiptCollection), ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)
	out, err := store.RenewRuntimeAgent(t.Context(), in)
	if err != nil || out.TokenID != current.TokenID || out.Generation != current.Generation || !out.Expires.Equal(claimTime.Add(time.Hour)) {
		t.Fatalf("renewal changed the credential or failed to extend it: %+v (%v)", out, err)
	}
	stored := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[10].Command)
	store, seen = mockTaskStore(t, append(base[:6:6], findTasksReply(receiptCollection, stored), ok)...)
	again, err := store.RenewRuntimeAgent(t.Context(), in)
	if err != nil || again != out || (*seen)[7].CommandName != "commitTransaction" {
		t.Fatalf("renewal did not replay its initial deadline: %+v (%v)", again, err)
	}
	in.RequestID, in.Lifetime = "shorten-1", 10*time.Second
	store, seen = mockTaskStore(t, append(base[:6:6], findTasksReply(receiptCollection), ok)...)
	_, err = store.RenewRuntimeAgent(t.Context(), in)
	assertClaimFault(t, err, "VALIDATION")
	if (*seen)[7].CommandName != "abortTransaction" {
		t.Fatal("short renewal reached the credential update")
	}
}
