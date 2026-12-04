// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestRuleGrant_CredentialRotationAndRevocationFenceTheStoredDraft(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "rule-grants-v29.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	before, err := store.applyMigrations(ctx, scripts[:29])
	if err != nil {
		t.Fatal(err)
	}
	const root = "isolated-owner-key-for-sql-29-rule-grants"
	owner, err := store.Authenticate(ctx, root, root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	issued, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Planner", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	after, err := store.Migrate(ctx)
	if err != nil || after.Version < 30 || len(after.History) < 30 || !slices.Equal(before.History, after.History[:29]) {
		t.Fatalf("grant migration changed previous history: %+v %v", after, err)
	}
	plannerFor := func(token string) Actor {
		t.Helper()
		actor, err := store.Authenticate(ctx, token, root)
		if err != nil {
			t.Fatal(err)
		}
		actor.accessChannel = accessMCP
		return actor
	}
	old := plannerFor(issued.Token)
	draft, override, err := store.discoverRuleGrants(ctx, old)
	if err != nil || draft || override {
		t.Fatalf("migration expanded legacy credentials without a grant: %t %t %v", draft, override, err)
	}
	if _, err := store.CreateRuleSet(ctx, owner, RuleSetInput{Slug: "released", Name: "Rule library"}); err != nil {
		t.Fatal(err)
	}
	enabled, revision := true, int64(0)
	grant := RuleGrantInput{RuleGrantActor: RuleGrantActor{Project: "demo", AgentID: issued.ID},
		Resource: ruleSetResource, ResourceID: "released", Action: editRuleDraft, Channel: accessMCP, Enabled: &enabled, ExpectedVersion: &revision}
	if _, err := store.PutRuleGrant(ctx, owner, grant); err != nil {
		t.Fatal(err)
	}
	fileVersion := 0
	in := RuleFileInput{RuleSet: "released", LogicalPath: "release.md", Body: "First approved edit", ExpectedVersion: &fileVersion}
	if _, err := store.PutRuleFile(ctx, old, in); err != nil {
		t.Fatal(err)
	}
	replacement, err := store.RotateAgent(ctx, owner, issued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.discoverRuleGrants(ctx, old); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("a replaced identity could still run discovery: %v", err)
	}
	fileVersion, in.Body = 1, "Second approved edit"
	if _, err := store.PutRuleFile(ctx, old, in); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("an in-flight identity survived rotation: %v", err)
	}
	current := plannerFor(replacement.Token)
	if _, err := store.PutRuleFile(ctx, current, in); err != nil {
		t.Fatalf("replacement credential lost its delegated rule grant: %v", err)
	}
	enabled, revision = false, 1
	if _, err := store.PutRuleGrant(ctx, owner, grant); err != nil {
		t.Fatal(err)
	}
	fileVersion, in.Body = 2, "Unapproved edit after revocation"
	if _, err := store.PutRuleFile(ctx, current, in); PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("a cached identity survived grant revocation: %v", err)
	}
	details, err := store.GetRuleSet(ctx, owner, RuleSetQuery{RuleSet: in.RuleSet, Draft: true})
	if err != nil || len(details.Files) != 1 || details.Files[0].Version != 2 || details.Files[0].Body != "Second approved edit" {
		t.Fatalf("revocation didn't preserve the authorized draft: %+v %v", details, err)
	}
}
