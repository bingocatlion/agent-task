// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoAssetRoleSharesOnlyOwnedDependencies(t *testing.T) {
	ctx, store := newMongoRoleCatalog(t)
	const project, foreign = "role-owner-project", "another-project"
	for _, rule := range []domain.RuleDefinition{
		{ID: "own-rule", ProjectID: project}, {ID: "foreign-rule", ProjectID: foreign}, {ID: "global-rule"},
	} {
		if err := store.PutRule(rule); err != nil {
			t.Fatal(err)
		}
	}
	contents := []byte{0, 255, 12, 65}
	for _, skill := range []domain.SkillDefinition{
		{ID: "own-skill", Name: "Own", ProjectID: project}, {ID: "foreign-skill", Name: "Private", ProjectID: foreign},
	} {
		if err := store.PutSkillSnapshot(skill, []assetstore.FileInput{{Path: "data.bin", Content: contents, Mode: 0o640}}, true); err != nil {
			t.Fatal(err)
		}
	}
	beforeFiles, ok := store.Skill("own-skill")
	if !ok || len(beforeFiles.FileRefs) != 1 {
		t.Fatal("missing skill manifest fixture")
	}
	draft := domain.AgentDefinition{
		ID: "mongo-shared-agent", Name: "Role", Prompt: "Original", ProjectID: project, Shared: true, Version: 1,
		Rules: []string{"rules/own-rule.md", "foreign-rule", "global-rule"}, Skills: []string{"skills/own-skill.md", "foreign-skill"},
		Hooks: []domain.AgentHook{{ID: " hook ", Name: " Hook ", Event: "Stop", Language: "SHELL", Script: " printf fixture "}},
	}
	if err := store.SaveAgent(draft, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	saved, ok := store.Agent(draft.ID)
	if !ok || !saved.Shared || !slices.Equal(saved.Rules, []string{"own-rule", "foreign-rule", "global-rule"}) ||
		!slices.Equal(saved.Skills, []string{"own-skill", "foreign-skill"}) || len(saved.Hooks) != 1 ||
		saved.Hooks[0].ID != "hook" || saved.Hooks[0].Language != "shell" || saved.Hooks[0].TimeoutSec != 10 {
		t.Fatal("role save did not normalize legacy binding paths and hooks")
	}
	for id, want := range map[string]bool{"own-rule": true, "foreign-rule": false, "global-rule": true} {
		if rule, ok := store.Rule(id); !ok || rule.Shared != want {
			t.Fatalf("rule %s sharing = %v, want %v", id, rule.Shared, want)
		}
	}
	if outsider, ok := store.Skill("foreign-skill"); !ok || outsider.Shared {
		t.Fatal("agent sharing changed a foreign private skill")
	}
	shared, ok := store.Skill("own-skill")
	if !ok || !shared.Shared || !reflect.DeepEqual(shared.FileRefs, beforeFiles.FileRefs) {
		t.Fatal("agent sharing modified the skill package manifest")
	}
	files, err := store.SkillFileContentsForSnapshot(shared)
	if err != nil || !bytes.Equal(files["data.bin"], contents) {
		t.Fatalf("agent sharing did not retain uploaded skill bytes: %v", err)
	}
	forged := saved
	forged.ProjectID = foreign
	if err := store.SaveAgent(forged, saved); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("role save with a foreign destination returned %v", err)
	}
	if err := store.ShareAgentAssets(forged); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("role share with a stale scope returned %v", err)
	}
	draft = saved
	draft.Prompt, draft.Version = "Edited", 2
	if err := store.SaveAgent(draft, saved); err != nil {
		t.Fatal(err)
	}
	history := store.AgentRevisions(saved.ID)
	if len(history) != 1 || history[0].Version != saved.Version || history[0].Kind != "agent" {
		t.Fatal("saved role and its history do not agree")
	}
	if _, ok := store.AgentRevision("wrong-role", history[0].ID); ok {
		t.Fatal("agent revision exposed through a different role ID")
	}
	if restored, err := store.RestoreAgentRevision(history[0].ID); err != nil || restored.Prompt != saved.Prompt || restored.Version != 3 {
		t.Fatalf("agent revision failed to restore with a new version: %v", err)
	}
	if err := store.DeleteAgent(saved.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RestoreAgentRevision(history[0].ID); err == nil {
		t.Fatal("an old revision resurrected a deleted role")
	}
	if err := store.SaveAgent(domain.AgentDefinition{ID: saved.ID, Name: "Recreated", ProjectID: foreign}, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	if len(store.AgentRevisions(saved.ID)) != 0 {
		t.Fatal("a recreated role inherited another project's private history")
	}
	requireCount(t, ctx, store.db.Collection(agentRevisionEntries), bson.D{{Key: "agent_id", Value: saved.ID}}, 2)
}

func TestMongoAssetRoleSharingRollsBackHistoryAndEarlierRules(t *testing.T) {
	ctx, store := newMongoRoleCatalog(t)
	draft := domain.AgentDefinition{ID: "role-share-rollback", Name: "Rollback", ProjectID: "role-project", Version: 1}
	if err := store.PutAgent(draft); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a-valid-rule", "z-unreadable-rule"} {
		if err := store.PutRule(domain.RuleDefinition{ID: id, ProjectID: draft.ProjectID}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.db.Collection(ruleCatalogEntries).UpdateOne(ctx, idFilter("z-unreadable-rule"),
		setFields(bson.D{{Key: "payload", Value: []byte("unreadable rule fixture")}})); err != nil {
		t.Fatal(err)
	}
	current, ok := store.Agent(draft.ID)
	if !ok {
		t.Fatal("missing role before transactional share")
	}
	draft.Shared, draft.Version, draft.Rules = true, 2, []string{"z-unreadable-rule", "a-valid-rule"}
	if err := store.SaveAgent(draft, current); err == nil {
		t.Fatal("saving a shared role accepted an unreadable stored dependency")
	}
	if retained, ok := store.Agent(draft.ID); !ok || retained.Shared || retained.Version != current.Version ||
		len(store.AgentRevisions(draft.ID)) != 0 {
		t.Fatal("failed dependency share persisted a role or history")
	}
	if rule, ok := store.Rule("a-valid-rule"); !ok || rule.Shared {
		t.Fatal("failed dependency share did not undo an earlier rule's mutation")
	}
}

func TestMongoAssetRoleRestoresOpaqueSQLRevision(t *testing.T) {
	ctx, store := newMongoRoleCatalog(t)
	legacy, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(legacy.Close)
	base := domain.AgentDefinition{ID: "legacy-agent", Name: "Legacy", ProjectID: "fixture", Prompt: "Original", Version: 1}
	if err := legacy.PutAgent(base); err != nil {
		t.Fatal(err)
	}
	updated := base
	updated.Prompt, updated.Version = "Edited", 2
	if err := legacy.PutAgent(updated); err != nil {
		t.Fatal(err)
	}
	history := legacy.AgentRevisions(base.ID)
	if len(history) != 1 || !strings.HasPrefix(history[0].ID, "agent-"+base.ID+"-") {
		t.Fatal("SQLite did not generate an opaque agent history identifier")
	}
	if err := store.PutAgent(updated); err != nil {
		t.Fatal(err)
	}
	source := history[0]
	if _, err := store.db.Collection(agentRevisionEntries).InsertOne(ctx, agentRevisionDoc{
		ID: source.ID, AgentID: base.ID, Generation: 1, ProjectID: base.ProjectID,
		Revision: source.Revision, Version: source.Version, Name: source.Name,
		Payload: source.Payload, CreatedAtNS: source.CreatedAt.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	if revision, ok := store.AgentRevision(base.ID, source.ID); !ok || revision.ID != source.ID || !bytes.Equal(revision.Payload, source.Payload) {
		t.Fatal("the imported agent history could not be found with its original ID")
	}
	if restored, err := store.RestoreAgentRevision(source.ID); err != nil || restored.Prompt != base.Prompt || restored.Version != 3 {
		t.Fatalf("opaque agent revision restore failed: %v", err)
	}
}

func TestMongoAssetSandboxReservedFallbackAndWorkflowScopes(t *testing.T) {
	ctx, store := newMongoRoleCatalog(t)
	id := domain.PlatformDefaultSandboxID
	if profile, ok := store.Sandbox(" GENERIC-DOCKER "); !ok || !reflect.DeepEqual(profile, assetstore.GenericDockerSandbox()) {
		t.Fatal("reserved sandbox alias did not return the platform recipe on an empty catalog")
	}
	legacy := domain.SandboxProfile{ID: id, Name: "Legacy conflict", ProjectID: "foreign", Driver: domain.SandboxDriverNative}
	payload, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Collection(sandboxCatalogEntries).InsertOne(ctx, sandboxCatalogDoc{ID: id, Name: legacy.Name, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if profile, ok := store.Sandbox(id); !ok || !reflect.DeepEqual(profile, assetstore.GenericDockerSandbox()) {
		t.Fatal("a project-owned legacy row shadowed the platform sandbox")
	}
	if err := store.PutSandbox(legacy); err == nil {
		t.Fatal("a project saved a reserved sandbox ID")
	}
	legacy.ProjectID, legacy.ID, legacy.Name = "platform", " GENERIC-DOCKER ", "Operator override"
	if err := store.PutSandbox(legacy); err != nil {
		t.Fatal(err)
	}
	if profile, ok := store.Sandbox(id); !ok || profile.Name != "Operator override" || !profile.Shared || profile.ProjectID != "platform" ||
		profile.Driver != domain.SandboxDriverNative || len(store.Sandboxes()) != 1 {
		t.Fatal("platform override did not preserve the reserved effective scope")
	}
	if err := store.DeleteSandbox(" GENERIC-DOCKER "); err == nil {
		t.Fatal("case-folded platform sandbox could be deleted")
	}
	const sandbox, role, project = "workflow-private-sandbox", "workflow-private-role", "asset-validation-project"
	if err := store.PutSandbox(domain.SandboxProfile{ID: sandbox, ProjectID: project, Name: "Scoped", Driver: domain.SandboxDriverSeatbelt,
		ReadOnlyRootFS: true, Dockerfile: &domain.SandboxDockerfile{Content: "FROM archive-fixture"}}); err != nil {
		t.Fatal(err)
	}
	if profile, ok := store.Sandbox(sandbox); !ok || profile.Driver != domain.SandboxDriverNative || profile.Dockerfile != nil || profile.ReadOnlyRootFS {
		t.Fatal("sandbox save did not canonicalize legacy driver fields")
	}
	mustMongoProjectError(t, store.PutSandbox(domain.SandboxProfile{
		ID: sandbox, Name: "Attempted scope change", ProjectID: "foreign-project", Driver: domain.SandboxDriverNative,
	}), apperr.Conflict)
	if err := store.SaveAgent(domain.AgentDefinition{ID: role, ProjectID: project, Name: "Scoped"}, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	workflow, err := OpenWorkflowsRepo(ctx, store.db, WorkflowLookups{Sandbox: store.LookupWorkflowSandbox, AgentScopes: store.ValidateWorkflowAgentScopes})
	if err != nil {
		t.Fatal(err)
	}
	valid := domain.WorkflowDefinition{
		ID: "workflow-with-mongo-assets", Name: "Scoped workflow", ProjectID: project, SandboxProfileID: sandbox,
		Nodes: []domain.WorkflowNode{{ID: "start", Type: "agent", AgentID: role}},
	}
	if _, err := workflow.SaveWorkflow(valid); err != nil {
		t.Fatal(err)
	}
	foreign := valid
	foreign.ID, foreign.ProjectID = "foreign-role-workflow", "foreign-project"
	if _, err := workflow.SaveWorkflow(foreign); err == nil || !strings.Contains(err.Error(), "角色") {
		t.Fatalf("workflow accepted a private foreign role: %v", err)
	}
	foreign.ID, foreign.Nodes = "foreign-sandbox-workflow", nil
	if _, err := workflow.SaveWorkflow(foreign); err == nil || !strings.Contains(err.Error(), "沙箱") {
		t.Fatalf("workflow accepted a private foreign sandbox: %v", err)
	}
	if err := store.DeleteSandbox(sandbox); err != nil {
		t.Fatal(err)
	}
	mustMongoProjectError(t, store.DeleteSandbox(sandbox), apperr.NotFound)
}

func TestMongoAssetSandboxScopeFencesConcurrentCreateAndRecreatedDelete(t *testing.T) {
	ctx, store := newMongoRoleCatalog(t)
	profile := domain.SandboxProfile{ID: "contended-sandbox", Name: "Contended sandbox", Driver: domain.SandboxDriverNative}
	type write struct {
		project string
		err     error
	}
	start, results := make(chan struct{}), make(chan write, 2)
	for _, project := range []string{"first-owner", "second-owner"} {
		go func() {
			<-start
			candidate := profile
			candidate.ProjectID = project
			results <- write{project: project, err: store.PutSandbox(candidate)}
		}()
	}
	close(start)
	first, second := <-results, <-results
	winner, loser := first, second
	if winner.err != nil {
		winner, loser = second, first
	}
	if winner.err != nil || loser.err == nil {
		t.Fatalf("concurrent sandbox claims should produce one winner: %v, %v", first.err, second.err)
	}
	mustMongoProjectError(t, loser.err, apperr.Conflict)

	observed, found, err := store.SandboxForDelete(ctx, profile.ID)
	if err != nil || !found || observed.Profile.ProjectID != winner.project || observed.Revision == "" {
		t.Fatalf("sandbox inspection did not preserve the winning owner and revision: %v", err)
	}
	if err := store.DeleteSandbox(profile.ID); err != nil {
		t.Fatal(err)
	}
	profile.ProjectID = loser.project
	if err := store.PutSandbox(profile); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteSandboxForSnapshot(ctx, observed); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale inspected revision deleted a recreated foreign-project sandbox: %v", err)
	}
	current, found, err := store.SandboxForDelete(ctx, profile.ID)
	if err != nil || !found || current.Profile.ProjectID != loser.project || current.Revision == observed.Revision {
		t.Fatalf("recreated sandbox lost its new owner or revision: %v", err)
	}
	if err := store.DeleteSandboxForSnapshot(ctx, current); err != nil {
		t.Fatal(err)
	}
}

func newMongoRoleCatalog(t *testing.T) (context.Context, *AssetsRepo) {
	t.Helper()
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	store, err := OpenAssetsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, store
}
