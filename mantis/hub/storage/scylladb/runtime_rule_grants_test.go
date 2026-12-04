// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaRuleGrants_FenceProjectChannelAndRotation(t *testing.T) {
	// Given two rule sets, an Agent and separate MCP and REST contexts.
	db, writer, key, other := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	for _, slug := range []string{"allowed", "foreign"} {
		if _, err := writer.CreateRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer,
			storage.RuleSetInput{Slug: slug, Name: slug}, "{}"); err != nil {
			t.Fatal(err)
		}
	}
	yes, no, zero, startVersion := true, false, 0, int64(0)
	subject := storage.RuleGrantActor{Project: key.Project, AgentID: "agent"}
	delegate := storage.RuleGrantInput{RuleGrantActor: subject, Resource: storage.RuleSetResource, ResourceID: "allowed",
		Action: storage.EditRuleDraft, Channel: storage.CredentialChannelMCP, Enabled: &yes, ExpectedVersion: &startVersion}
	over := storage.RuleGrantInput{RuleGrantActor: subject, Resource: storage.ProjectRuleResource, ResourceID: key.Project,
		Action: storage.EditRuleOverride, Channel: storage.CredentialChannelREST, Enabled: &yes, ExpectedVersion: &startVersion}
	draft := storage.RuleFileInput{RuleSet: "allowed", LogicalPath: "AGENTS.md", Target: "all", MergeMode: "append",
		Body: "Run the delegated check.", ExpectedVersion: &zero, AppliesToLabels: []string{"incident"}}

	// When the Owner opens each grant on only its intended channel.
	_, err := peer.WriteRuntimeRuleFile(mcp, key.Tenant, testAgentBearer, draft, encodeRuntimeRuleSelector(draft.AppliesToLabels), false)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = peer.WriteRuntimeRuleGrant(ctx, key.Tenant, testAgentBearer, delegate)
	assertRuntimeFault(t, err, "FORBIDDEN")
	saved, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, testOwnerBearer, delegate)
	if err != nil || saved.Version != 1 || !saved.Enabled {
		t.Fatalf("could not delegate rules: %+v %v", saved, err)
	}
	if _, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, testOwnerBearer, over); err != nil {
		t.Fatal(err)
	}
	_, err = peer.WriteRuntimeRuleGrant(ctx, key.Tenant, testOwnerBearer, delegate)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	grantRows, err := peer.ListRuntimeRuleGrants(ctx, key.Tenant, testOwnerBearer, subject)
	if err != nil || len(grantRows) != 2 {
		t.Fatalf("missing primary credential grants: %+v %v", grantRows, err)
	}

	// Then only the scoped object, exact credential and channel permit editing.
	identity, canDraft, canOverride, err := peer.ReadRuntimeRuleGrantsForDiscovery(mcp, key.Tenant, testAgentBearer)
	if err != nil || identity.ID != subject.AgentID || !canDraft || canOverride {
		t.Fatalf("wrong MCP discovery: %+v %t %t %v", identity, canDraft, canOverride, err)
	}
	_, err = peer.WriteRuntimeRuleFile(rest, key.Tenant, testAgentBearer, draft, encodeRuntimeRuleSelector(draft.AppliesToLabels), false)
	assertRuntimeFault(t, err, "FORBIDDEN")
	outside := draft
	outside.RuleSet = "foreign"
	_, err = peer.WriteRuntimeRuleFile(mcp, key.Tenant, testAgentBearer, outside, encodeRuntimeRuleSelector(outside.AppliesToLabels), false)
	assertRuntimeFault(t, err, "FORBIDDEN")
	issued, err := writer.IssueRuntimeCredential(ctx, storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project,
		AgentID: subject.AgentID, OwnerCredential: testOwnerBearer, NewCredential: "independent-rule-test-token",
		Lifetime: time.Hour, Channel: storage.CredentialChannelMCP})
	if err != nil {
		t.Fatal(err)
	}
	_, err = peer.WriteRuntimeRuleFile(mcp, key.Tenant, issued.Token, draft, encodeRuntimeRuleSelector(draft.AppliesToLabels), false)
	assertRuntimeFault(t, err, "FORBIDDEN")
	written, err := peer.WriteRuntimeRuleFile(mcp, key.Tenant, testAgentBearer, draft, encodeRuntimeRuleSelector(draft.AppliesToLabels), false)
	if err != nil || written.Author != subject.AgentID {
		t.Fatalf("draft edit lost its delegated author: %+v %v", written, err)
	}
	view, err := peer.ReadRuntimeRuleSet(mcp, key.Tenant, testAgentBearer, storage.RuleSetQuery{RuleSet: "allowed", Draft: true})
	if err != nil || len(view.Files) != 1 || !slices.Equal(view.Files[0].AppliesToLabels, draft.AppliesToLabels) || view.DraftDigest == "" {
		t.Fatalf("delegated draft read lost labeled content: %+v %v", view, err)
	}
	_, err = peer.ReadRuntimeRuleSet(mcp, key.Tenant, testAgentBearer, storage.RuleSetQuery{
		RuleSetScope: storage.RuleSetScope{Project: other.Project}, RuleSet: "allowed", Draft: true})
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = peer.ReleaseRuntimeRuleSet(mcp, key.Tenant, testAgentBearer, storage.RuleSetReleaseInput{
		RuleSet: "allowed", ExpectedRelease: &zero, RequestID: "must-not-release"}, "{}", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	assertRuntimeFault(t, err, "FORBIDDEN")

	override := storage.RuleOverrideInput{Project: key.Project, LogicalPath: draft.LogicalPath, Target: "all", MergeMode: "append",
		Body: "Review the project checklist.", ExpectedVersion: &zero}
	_, err = peer.WriteRuntimeRuleOverride(mcp, key, testAgentBearer, override, false)
	assertRuntimeFault(t, err, "FORBIDDEN")
	if _, err := peer.WriteRuntimeRuleOverride(rest, key, testAgentBearer, override, false); err != nil {
		t.Fatal(err)
	}
	managed, err := peer.ReadRuntimeRuleManagement(rest, key, testAgentBearer, "")
	if err != nil || !managed.CanEditOverrides || len(managed.Overrides) != 1 || managed.Variables != nil {
		t.Fatalf("delegated management returned wrong scope: %+v %v", managed, err)
	}

	rotated, err := writer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project,
		AgentID: subject.AgentID, OwnerCredential: testOwnerBearer, NewCredential: "new-primary-rule-test-token",
		Lifetime: time.Hour, Grace: time.Minute})
	if err != nil || rotated.PreviousExpiresAt == nil {
		t.Fatalf("could not rotate with a grace period: %+v %v", rotated.RuntimeCredentialMetadata, err)
	}
	if _, err := peer.AuthenticateRuntime(mcp, key.Tenant, testAgentBearer); err != nil {
		t.Fatalf("old token should still authenticate during its grace period: %v", err)
	}
	_, err = peer.ReadRuntimeRuleSet(mcp, key.Tenant, testAgentBearer, storage.RuleSetQuery{RuleSet: "allowed", Draft: true})
	assertRuntimeFault(t, err, "FORBIDDEN")
	if _, err := peer.ReadRuntimeRuleSet(mcp, key.Tenant, rotated.Token, storage.RuleSetQuery{RuleSet: "allowed", Draft: true}); err != nil {
		t.Fatalf("new primary lost current policy: %v", err)
	}
	delegate.Enabled, delegate.ExpectedVersion = &no, &saved.Version
	db.beforeCAS = func() {
		db.beforeCAS = nil
		if _, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, testOwnerBearer, delegate); err != nil {
			t.Fatal(err)
		}
	}
	draft.Body, draft.ExpectedVersion = "This stale draft must not publish.", &written.Version
	_, err = peer.WriteRuntimeRuleFile(mcp, key.Tenant, rotated.Token, draft, encodeRuntimeRuleSelector(draft.AppliesToLabels), false)
	assertRuntimeFault(t, err, "FORBIDDEN")
	final, err := peer.ReadRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer, storage.RuleSetQuery{RuleSet: "allowed", Draft: true})
	if err != nil || len(final.Files) != 1 || final.Files[0].Body != written.Body || final.Files[0].Version != written.Version {
		t.Fatalf("stale edit changed the authoritative draft after revocation: %+v %v", final, err)
	}
	_, canDraft, _, err = peer.ReadRuntimeRuleGrantsForDiscovery(mcp, key.Tenant, rotated.Token)
	if err != nil || canDraft {
		t.Fatalf("revoked grant still advertised: %t %v", canDraft, err)
	}
	_, err = peer.ReadRuntimeRuleSet(mcp, key.Tenant, rotated.Token, storage.RuleSetQuery{RuleSet: "allowed", Draft: true})
	assertRuntimeFault(t, err, "FORBIDDEN")
	events, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	var draftEdits, overrides int
	for _, e := range events.Items {
		if e.Actor == subject.AgentID {
			if e.Kind == "rule.draft_changed" && e.Status == delegate.ResourceID {
				draftEdits++
			}
			if e.Kind == "project.rules_changed" && e.Status == draft.LogicalPath {
				overrides++
			}
		}
	}
	if draftEdits != 1 || overrides != 1 {
		t.Fatalf("wrong delegated audit history: draft=%d, override=%d", draftEdits, overrides)
	}

	snapshot, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := snapshot.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(image.Unmapped) != 0 || len(image.RuleGrants) != 2 {
		t.Fatalf("rule grants were not mapped to the current credential: %v %v", image.Unmapped, err)
	}
	for _, grant := range image.RuleGrants {
		if grant.TokenID != rotated.TokenID {
			t.Fatalf("archive associated rule grants with a historical primary: %+v", grant.RuleGrant)
		}
	}
	restored := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := restored.RestoreTenantArchive(ctx, archive); err != nil {
		t.Fatal(err)
	}
	_, err = restored.ReadRuntimeRuleSet(mcp, key.Tenant, rotated.Token, storage.RuleSetQuery{RuleSet: "allowed", Draft: true})
	assertRuntimeFault(t, err, "FORBIDDEN")
	if _, err := restored.ReadRuntimeRuleOverride(rest, key, rotated.Token, storage.RuleOverrideQuery{
		Project: key.Project, LogicalPath: override.LogicalPath, Target: "all"}); err != nil {
		t.Fatalf("archive did not preserve active REST grant: %v", err)
	}

	bucket, found, err := readRuntimeRuleGrantBucket(ctx, snapshot, subject.AgentID)
	if err != nil || !found {
		t.Fatalf("missing grant bucket: %v", err)
	}
	bucket.TokenID = issued.TokenID
	broken, err := json.Marshal(bucket)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err = snapshot.Apply(ctx, []Mutation{{Key: runtimeRuleGrantKey(subject.AgentID), Value: broken}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err = snapshot.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchive(ctx, archive); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("archive accepted a rule grant reassigned to an independent credential: %v", err)
	}

}
