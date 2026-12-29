// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

func TestScyllaExecutionAssetRoleSharesOwnedDependenciesAndKeepsHistoryScoped(t *testing.T) {
	ctx, first, peer := testScyllaAssetPackages(t)
	const project, foreign = "role-owner-project", "other-role-project"
	for _, rule := range []domain.RuleDefinition{{ID: "own-rule", ProjectID: project, Priority: 9}, {ID: "foreign-rule", ProjectID: foreign},
		{ID: "global-rule", Priority: 4}} {
		if err := first.PutRule(rule); err != nil {
			t.Fatal(err)
		}
	}
	data := []byte{0, 53, 255, 2}
	for _, skill := range []domain.SkillDefinition{{ID: "own-skill", Name: "Own", ProjectID: project}, {ID: "foreign-skill", Name: "Foreign", ProjectID: foreign}} {
		if err := first.PutSkillSnapshot(skill, []assetstore.FileInput{{Path: "data.bin", Content: data, Mode: 0o640}}, true); err != nil {
			t.Fatal(err)
		}
	}
	private := domain.MCPServerDefinition{ID: "private-tool", Name: "Private", Scope: "personal", OwnerUserID: 99, Transport: "stdio", Command: "fixture"}
	if _, err := first.SaveMCPServers(assetstore.MCPServerChange{Definition: private}); err != nil {
		t.Fatal(err)
	}
	priorSkill, found := peer.Skill("own-skill")
	if !found || len(priorSkill.FileRefs) != 1 {
		t.Fatal("skill package fixture is missing")
	}
	role := domain.AgentDefinition{ID: "scylla-shared-role", Name: "Original", Version: 1, ProjectID: project, Shared: true, Prompt: "first prompt",
		Rules: []string{"rules/own-rule.md", "global-rule", "foreign-rule"}, Skills: []string{"skills/own-skill.md", "foreign-skill"}, MCPServers: []string{private.ID},
		Hooks: []domain.AgentHook{{ID: " stop ", Name: " Stop ", Event: "Stop", Language: "SHELL", Script: "printf 'fixture'"}}}
	if err := first.SaveAgent(role, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	saved, found := peer.Agent(role.ID)
	if !found || !saved.Shared || !slices.Equal(saved.Rules, []string{"own-rule", "global-rule", "foreign-rule"}) ||
		!slices.Equal(saved.Skills, []string{"own-skill", "foreign-skill"}) || len(saved.Hooks) != 1 || saved.Hooks[0].ID != "stop" || saved.Hooks[0].TimeoutSec != 10 {
		t.Fatalf("role normalization or sharing projection missing: %+v", saved)
	}
	for id, want := range map[string]bool{"own-rule": true, "global-rule": true, "foreign-rule": false} {
		if row, ok := peer.Rule(id); !ok || row.Shared != want {
			t.Fatalf("unexpected rule sharing for %s", id)
		}
	}
	if list := peer.Rules(); len(list) != 3 || list[0].ID != "own-rule" || list[1].ID != "global-rule" {
		t.Fatal("rule priority ordering differs")
	}
	if skill, ok := peer.Skill("foreign-skill"); !ok || skill.Shared {
		t.Fatal("foreign private skill was widened")
	}
	shared, found := peer.Skill("own-skill")
	if !found || !shared.Shared || !slices.Equal(shared.FileRefs, priorSkill.FileRefs) {
		t.Fatal("sharing changed the skill manifest")
	}
	if files, err := peer.SkillFileContentsForSnapshot(shared); err != nil || !bytes.Equal(files["data.bin"], data) {
		t.Fatalf("shared file bytes drifted: %v", err)
	}
	if mcp, ok := peer.MCPServer(private.ID); !ok || mcp.Scope != private.Scope || mcp.ProjectID != "" || mcp.OwnerUserID != private.OwnerUserID {
		t.Fatal("sharing a role implicitly changed personal MCP authority")
	}
	workflow := domain.WorkflowDefinition{ProjectID: foreign, Nodes: []domain.WorkflowNode{{Type: "agent", AgentID: role.ID}}}
	if err := peer.ValidateWorkflowAgentScopes(ctx, workflow); err != nil {
		t.Fatalf("shared role was inaccessible to workflow: %v", err)
	}
	changed := saved
	changed.Shared, changed.Prompt, changed.Version = false, "edited prompt", 2
	if err := first.SaveAgent(changed, saved); err != nil {
		t.Fatal(err)
	}
	if err := peer.ValidateWorkflowAgentScopes(ctx, workflow); err == nil {
		t.Fatal("private foreign role became a workflow asset")
	}
	current, found := peer.Agent(role.ID)
	if !found {
		t.Fatal("edited role not present")
	}
	if _, err := peer.AgentRevisionsForSnapshot(saved); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale previously shared role could read private history: %v", err)
	}
	history, err := peer.AgentRevisionsForSnapshot(current)
	if err != nil || len(history) != 1 || history[0].Version != 1 {
		t.Fatalf("expected original scope revision: %+v, %v", history, err)
	}
	if _, ok := first.AgentRevision("wrong-role", history[0].ID); ok {
		t.Fatal("unrelated role could read the revision")
	}
	if restored, err := first.RestoreAgentRevisionForSnapshot(current, history[0].ID); err != nil || restored.Prompt != role.Prompt || restored.Version != 3 {
		t.Fatalf("restore did not preserve original prompt at a fresh version: %+v, %v", restored, err)
	}
	for _, entry := range []domain.AgentDefinition{
		{ID: "catalog-a", Name: "Original", ProjectID: project},
		{ID: "catalog-z", Name: "Zulu", ProjectID: foreign},
	} {
		if err := peer.PutAgent(entry); err != nil {
			t.Fatal(err)
		}
	}
	listed := first.Agents()
	if len(listed) != 3 || listed[0].ID != "catalog-a" || listed[1].ID != role.ID || listed[2].ID != "catalog-z" {
		t.Fatalf("fresh role list did not use stable name and ID ordering: %+v", listed)
	}
	if listed[1].Version != 3 || listed[1].Prompt != role.Prompt || listed[2].ProjectID != foreign {
		t.Fatal("role list returned a stale revision or lost ownership")
	}
	const disposableRule = "unattached-rule"
	if err := first.PutRule(domain.RuleDefinition{ID: disposableRule, Name: "Unattached", ProjectID: project}); err != nil {
		t.Fatal(err)
	}
	if err := peer.DeleteRule(disposableRule); err != nil {
		t.Fatal(err)
	}
	if _, ok := first.Rule(disposableRule); ok || len(first.Rules()) != 3 {
		t.Fatal("deleting one unattached rule changed the rest of the catalog")
	}
	if err := first.DeleteRule(disposableRule); err == nil {
		t.Fatal("deleting an already removed rule reported success")
	} else if failure, ok := apperr.As(err); !ok || failure.Kind != apperr.NotFound {
		t.Fatalf("repeat rule deletion returned %v", err)
	}
	if err := first.DeleteAgent(role.ID); err != nil {
		t.Fatal(err)
	}
	if err := peer.SaveAgent(domain.AgentDefinition{ID: role.ID, Name: "Fresh role", ProjectID: foreign}, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	if history := first.AgentRevisions(role.ID); len(history) != 0 {
		t.Fatal("recreated role inherited a former generation's history")
	}
	if _, err := peer.RestoreAgentRevision(history[0].ID); err == nil {
		t.Fatal("old revision restored through a new generation")
	}
	if _, _, err := peer.AgentRevisionForSnapshot(current, history[0].ID); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("authorizing old role snapshot exposed new generation: %v", err)
	}
}

func TestScyllaExecutionAssetRoleCatalogRollbackAndExactSnapshotRace(t *testing.T) {
	ctx, first, peer := testScyllaAssetPackages(t)
	const project = "atomic-agent-project"
	role := domain.AgentDefinition{ID: "atomic-role", Name: "Atomic role", Prompt: "original", Version: 1, ProjectID: project}
	if err := first.SaveAgent(role, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	if err := first.PutRule(domain.RuleDefinition{ID: "first-rule", ProjectID: project, Content: "private rule"}); err != nil {
		t.Fatal(err)
	}
	if err := first.mutateAssets(ctx, func(tx *assetCatalogMutation) error {
		tx.put(assetCatalogRecord{key: ruleKey("zzz-corrupt"), payload: []byte(`{"id":"unexpected"}`)})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before, ok := peer.Agent(role.ID)
	if !ok {
		t.Fatal("role fixture missing")
	}
	bad := before
	bad.Prompt, bad.Shared, bad.Rules = "must roll back", true, []string{"first-rule", "zzz-corrupt"}
	if err := first.SaveAgent(bad, before); !errors.Is(err, errAssetCatalogInvalid) {
		t.Fatalf("corrupt authority was treated as absent: %v", err)
	}
	if updated, ok := peer.Agent(role.ID); !ok || updated.Prompt != before.Prompt || updated.Shared || !updated.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatal("failed atomic save changed the role")
	}
	if record, ok := peer.Rule("first-rule"); !ok || record.Shared {
		t.Fatal("failed atomic save widened earlier direct Rule")
	}
	if history, err := peer.AgentRevisionsForSnapshot(before); err != nil || len(history) != 0 {
		t.Fatalf("failed save leaked revision: %+v, %v", history, err)
	}
	start := make(chan struct{})
	result := make(chan error, 2)
	for i, repo := range []*AssetsRepo{first, peer} {
		go func() {
			<-start
			proposal := before
			proposal.Prompt = []string{"first contender", "second contender"}[i]
			result <- repo.SaveAgent(proposal, before)
		}()
	}
	close(start)
	var applied, refused int
	for range 2 {
		switch err := <-result; {
		case err == nil:
			applied++
		case errors.Is(err, assetstore.ErrChanged):
			refused++
		default:
			t.Fatalf("unexpected competing asset response: %v", err)
		}
	}
	if applied != 1 || refused != 1 || len(peer.AgentRevisions(role.ID)) != 1 {
		t.Fatalf("concurrent asset snapshot had more than one winner: %d applied, %d refused", applied, refused)
	}
}
