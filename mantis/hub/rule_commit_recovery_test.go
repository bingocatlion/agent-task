// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"strings"
	"testing"
)

func TestSQLiteRuleCommands_ReconcileOriginalReceipts_WhenCommitReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project, slug = "demo", "review-manual"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	create := RuleSetInput{Slug: slug, Name: "Review manual", Global: true, RequestID: "create"}
	checkSQLiteCommandCommit(t, "create rule set", peer, fail(func() {}), func(s *Store) (RuleSet, error) {
		return s.CreateRuleSet(ctx, owner, create)
	})
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Rule editor", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	editor, err := peer.Authenticate(ctx, agent.Token, "")
	if err != nil {
		t.Fatal(err)
	}
	editor.accessChannel = accessREST
	enabled, zero, zero64 := true, 0, int64(0)
	subject := RuleGrantActor{Project: project, AgentID: editor.ID}
	grantDraft := RuleGrantInput{RuleGrantActor: subject, Resource: ruleSetResource, ResourceID: slug,
		Action: editRuleDraft, Channel: accessREST, Enabled: &enabled, ExpectedVersion: &zero64, RequestID: "grant-draft"}
	draftGrant := checkSQLiteCommandCommit(t, "grant rule draft authority", peer, fail(func() {}), func(s *Store) (RuleGrant, error) {
		return s.PutRuleGrant(ctx, owner, grantDraft)
	})
	draft := RuleFileInput{RuleSet: slug, LogicalPath: "AGENTS.md", Body: "Review the original evidence.", ExpectedVersion: &zero, RequestID: "draft"}
	first := checkSQLiteCommandCommit(t, "save delegated draft", peer, fail(func() {}), func(s *Store) (RuleFileVersion, error) {
		return s.PutRuleFile(ctx, editor, draft)
	})
	release := RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: &zero, RequestID: "release-first"}
	failed := fail(func() {
		next := draft
		next.ExpectedVersion, next.RequestID, next.Body = &first.Version, "draft-next", "Review the newest evidence."
		if _, err := peer.PutRuleFile(ctx, owner, next); err != nil {
			t.Fatal(err)
		}
		one := 1
		if _, err := peer.ReleaseRuleSet(ctx, owner, RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: &one, RequestID: "release-next"}); err != nil {
			t.Fatal(err)
		}
	})
	prior := checkSQLiteCommandCommit(t, "release rule set", peer, failed, func(s *Store) (RuleSetRelease, error) {
		return s.ReleaseRuleSet(ctx, owner, release)
	})
	if prior.Release != 1 {
		t.Fatalf("expected original release, got %d", prior.Release)
	}

	bind := RuleSetBinding{Project: project, RuleSet: slug, PinnedRelease: &prior.Release, Priority: 3, RequestID: "bind"}
	checkSQLiteCommandCommit(t, "bind rule set", peer, fail(func() {}), func(s *Store) (RuleSetBinding, error) {
		return s.BindRuleSet(ctx, owner, bind)
	})
	remove := bind
	remove.RequestID = "remove"
	failed = fail(func() {
		replacement := bind
		replacement.RequestID, replacement.Priority, replacement.PinnedRelease = "rebind", 7, nil
		if _, err := peer.BindRuleSet(ctx, owner, replacement); err != nil {
			t.Fatal(err)
		}
	})
	checkSQLiteCommandCommit(t, "unbind rule set", peer, failed, func(s *Store) (empty, error) {
		return s.UnbindRuleSet(ctx, owner, remove)
	})
	management, err := peer.ReadRuleManagement(ctx, owner, RuleSetScope{Project: project})
	if err != nil || len(management.Bindings) != 1 || management.Bindings[0].Priority != 7 || management.Bindings[0].PinnedRelease != nil {
		t.Fatalf("readback changed the current binding: %+v (%v)", management.Bindings, err)
	}
	rules, err := peer.Rules(ctx, owner, RuleQuery{Project: project})
	if err != nil || !strings.Contains(rules.Content, "Review the newest evidence.") {
		t.Fatalf("readback reverted the active rule release: %v", err)
	}

	vars := ProjectRuleVariablesInput{Project: project, ExpectedRevision: &zero, RequestID: "variables", Variables: map[string]any{"team": "QA"}}
	checkSQLiteCommandCommit(t, "save rule variables", peer, fail(func() {}), func(s *Store) (ProjectRuleVariables, error) {
		return s.SetProjectRuleVariables(ctx, owner, vars)
	})
	overrideGrant := RuleGrantInput{RuleGrantActor: subject, Resource: projectRuleResource, ResourceID: project,
		Action: editRuleOverride, Channel: accessREST, Enabled: &enabled, ExpectedVersion: &zero64}
	if _, err := writer.PutRuleGrant(ctx, owner, overrideGrant); err != nil {
		t.Fatal(err)
	}
	override := RuleOverrideInput{Project: project, LogicalPath: "AGENTS.md", Body: "Review the project evidence.",
		ExpectedVersion: &zero, RequestID: "override"}
	checkSQLiteCommandCommit(t, "save delegated override", peer, fail(func() {}), func(s *Store) (RuleOverride, error) {
		return s.PutProjectRuleOverride(ctx, editor, override)
	})

	legacy := RuleInput{Slug: "legacy-review", Body: "Record the review outcome.", RequestID: "legacy-publish"}
	published := checkSQLiteCommandCommit(t, "publish legacy rule", peer, fail(func() {}), func(s *Store) (Rule, error) {
		return s.PublishRule(ctx, owner, legacy)
	})
	legacyBinding := RuleBinding{Project: project, Slug: legacy.Slug, Version: &published.Version, RequestID: "legacy-bind"}
	checkSQLiteCommandCommit(t, "bind legacy rule", peer, fail(func() {}), func(s *Store) (RuleBinding, error) {
		return s.BindRule(ctx, owner, legacyBinding)
	})

	failed = fail(func() {
		disabled := false
		revoke := grantDraft
		revoke.RequestID, revoke.Enabled, revoke.ExpectedVersion = "revoke-draft", &disabled, &draftGrant.Version
		if _, err := peer.PutRuleGrant(ctx, owner, revoke); err != nil {
			t.Fatal(err)
		}
	})
	draft.LogicalPath, draft.RequestID = "additional.md", "revoked-before-readback"
	if out, err := failed.PutRuleFile(ctx, editor, draft); PublicFault(err).Code != "FORBIDDEN" || out.Body != "" {
		t.Errorf("revoked delegate should receive no original draft: %v", err)
	}
	countOwnerProvisioningEvents(t, writer, "rule.released", 2)
	countOwnerProvisioningEvents(t, writer, "rule.draft_changed", 2)
	countOwnerProvisioningEvents(t, writer, "rule.grant_changed", 3)
	countOwnerProvisioningEvents(t, writer, "project.rules_changed", 5)
}

func TestSQLiteRuleRelease_StaysUnpublished_WhenCommitRollsBack(t *testing.T) {
	ctx := t.Context()
	writer, owner, _, inject := credentialCommitFixture(t)
	const slug = "pending-review"
	if _, err := writer.CreateRuleSet(ctx, owner, RuleSetInput{Slug: slug, Name: "Pending review", Global: true}); err != nil {
		t.Fatal(err)
	}
	zero := 0
	if _, err := writer.PutRuleFile(ctx, owner, RuleFileInput{
		RuleSet: slug, LogicalPath: "AGENTS.md", Body: "Check evidence before approval.", ExpectedVersion: &zero,
	}); err != nil {
		t.Fatal(err)
	}
	input := RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: &zero, RequestID: "release-rollback"}
	out, err := inject(false, func() {}).ReleaseRuleSet(ctx, owner, input)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || out.Release != 0 {
		t.Fatalf("rolled-back rule release should remain unconfirmed: %v", err)
	}
	countOwnerProvisioningEvents(t, writer, "rule.released", 0)

	retry, err := writer.ReleaseRuleSet(ctx, owner, input)
	if err != nil || retry.Release != 1 {
		t.Fatalf("explicit retry did not publish original rule draft: %+v (%v)", retry, err)
	}
	countOwnerProvisioningEvents(t, writer, "rule.released", 1)
}
