// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"bytes"
	"context"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/workflowstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoExecutionCatalogRuntimeBundleAndFrozenSandbox(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	assets, err := executionmongo.OpenAssetsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{
		Sandbox: assets.LookupWorkflowSandbox, AgentScopes: assets.ValidateWorkflowAgentScopes,
	})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	e := NewWithExecutionCatalogs(sql, nil, workflows, assets)
	e.ConfigureExecution("catalog-test", "catalog-test", time.Minute, false)

	const project, foreign = "catalog-owner", "catalog-foreign"
	sandbox := domain.SandboxProfile{
		ID: "catalog-private-native", Name: "Mongo project sandbox", ProjectID: project,
		Driver: domain.SandboxDriverNative, Environment: map[string]string{"CATALOG_FIXTURE": "frozen"},
	}
	rule := domain.RuleDefinition{ID: "catalog-rule", Name: "Project rule", ProjectID: project, Content: "project rule content"}
	skill := domain.SkillDefinition{ID: "catalog-skill", Name: "Project skill", ProjectID: project, Content: "project skill content"}
	server := domain.MCPServerDefinition{
		ID: "catalog-mcp", Name: "Project MCP", Scope: "project", ProjectID: project, Transport: "stdio", Command: "fixture-command",
	}
	role := domain.AgentDefinition{
		ID: "catalog-role", Name: "Project role", ProjectID: project, ExecutorID: "codex", Prompt: "project role prompt",
		Rules: []string{rule.ID}, Skills: []string{skill.ID}, MCPServers: []string{server.ID},
	}
	skillFixture, mcpFixture := []byte{0, 1, 255, 0}, []byte{255, 2, 0, 3}
	if err := assets.PutSandbox(sandbox); err != nil {
		t.Fatal(err)
	}
	if err := assets.PutRule(rule); err != nil {
		t.Fatal(err)
	}
	if err := assets.PutSkillSnapshot(skill, []assetstore.FileInput{{Path: "data.bin", Content: skillFixture}}, true); err != nil {
		t.Fatal(err)
	}
	if _, err := assets.SaveMCPServers(assetstore.MCPServerChange{Definition: server}); err != nil {
		t.Fatal(err)
	}
	if err := assets.PutMCPFiles(server.ID, []assetstore.FileInput{{Path: "fixture/input.bin", Content: mcpFixture}}); err != nil {
		t.Fatal(err)
	}
	if err := assets.SaveAgent(role, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	wf, err := workflows.SaveWorkflow(domain.WorkflowDefinition{
		ID: "catalog-workflow", Name: "Runtime catalog fixture", ProjectID: project, SandboxProfileID: sandbox.ID,
		Nodes: []domain.WorkflowNode{{ID: "fixture", Name: "Fixture", Type: "agent", AgentID: role.ID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := e.StartWithRepositories(ctx, wf.ID, "fixture", nil, domain.TelemetryContext{ProjectID: project})
	if err != nil {
		t.Fatal(err)
	}
	if run.ID == "" || run.WorkflowSnapshot.Revision != wf.Revision ||
		run.WorkflowSnapshot.SandboxSnapshot == nil || run.WorkflowSnapshot.SandboxSnapshot.Profile.Environment["CATALOG_FIXTURE"] != "frozen" {
		t.Fatal("start did not persist the MongoDB workflow and freeze its sandbox")
	}
	role, ok := e.runtimeWorkflowAgent(run.WorkflowSnapshot, role.ID, project)
	if !ok || role.Prompt != "project role prompt" {
		t.Fatal("runtime did not resolve the MongoDB project role")
	}
	bundle := e.resolveAssets(role, project, wf.ID, 0)
	if len(bundle.Rules) != 1 || bundle.Rules[0].Content != rule.Content ||
		len(bundle.Skills) != 1 || !bytes.Equal(bundle.SkillFiles[skill.ID]["data.bin"], skillFixture) ||
		len(bundle.MCPServers) != 1 || !bytes.Equal(bundle.MCPFiles[server.ID]["fixture/input.bin"], mcpFixture) {
		t.Fatalf("runtime did not load the full project bundle: rules=%d skills=%d MCP=%d", len(bundle.Rules), len(bundle.Skills), len(bundle.MCPServers))
	}
	if _, found := e.runtimeWorkflowAgent(wf, role.ID, foreign); found {
		t.Fatal("runtime resolved the private MongoDB role in a foreign project")
	}
	outside := e.resolveAssets(role, foreign, wf.ID, 0)
	if len(outside.Rules)+len(outside.Skills)+len(outside.MCPServers)+len(outside.SkillFiles)+len(outside.MCPFiles) != 0 {
		t.Fatal("runtime returned private role dependencies in a foreign project")
	}
	if _, err := e.lookupRuntimeSandbox(ctx, sandbox.ID, foreign); err == nil {
		t.Fatal("runtime resolved a private MongoDB sandbox in a foreign project")
	}
	sandbox.Environment["CATALOG_FIXTURE"] = "current"
	if err := assets.PutSandbox(sandbox); err != nil {
		t.Fatal(err)
	}
	if profile, _, err := e.workspaceSandboxProfile(run); err != nil || profile.Environment["CATALOG_FIXTURE"] != "frozen" {
		t.Fatalf("workspace playback did not preserve the frozen profile: %v", err)
	}
	run.WorkflowSnapshot.SandboxSnapshot = nil
	if profile, _, err := e.workspaceSandboxProfile(run); err != nil || profile.Environment["CATALOG_FIXTURE"] != "current" {
		t.Fatalf("legacy workspace fallback did not use the current MongoDB sandbox: %v", err)
	}

	genericRule, genericSkill, genericRole := rule, skill, role
	genericRule.ProjectID, genericRule.Content = "", "bundled rule"
	genericSkill.ProjectID, genericSkill.Content = "", "bundled skill"
	genericRole.ProjectID, genericRole.Prompt, genericRole.MCPServers = "", "bundled role", nil
	generic := domain.WorkflowDefinition{
		ID: "catalog-template", Name: "Generic fixture", AutoSelectSandbox: true,
		Nodes: []domain.WorkflowNode{{ID: "fixture", Name: "Fixture", Type: "agent", AgentID: genericRole.ID}},
	}
	if err := workflows.PutGenericTemplate(workflowstore.GenericTemplate{
		Workflow: generic, Agents: []domain.AgentDefinition{genericRole}, Rules: []domain.RuleDefinition{genericRule},
		Skills: []domain.SkillDefinition{genericSkill},
	}); err != nil {
		t.Fatal(err)
	}
	generic, ok = workflows.GenericWorkflowByID(generic.ID)
	if !ok {
		t.Fatal("generic MongoDB workflow missing after import")
	}
	genericRole, ok = e.runtimeWorkflowAgent(generic, role.ID, project)
	if !ok || genericRole.Prompt != "bundled role" {
		t.Fatal("project role shadowed the active generic role")
	}
	genericRole.Prompt = "edited bundled role"
	if _, err := workflows.UpdateGenericAgent(generic.ID, genericRole); err != nil {
		t.Fatal(err)
	}
	genericRole, ok = e.runtimeWorkflowAgent(generic, role.ID, project)
	if !ok || genericRole.Prompt != "edited bundled role" {
		t.Fatal("runtime served an obsolete generic role")
	}
	template := e.resolveAssets(genericRole, project, generic.ID, 0)
	if len(template.Rules) != 1 || template.Rules[0].Content != genericRule.Content ||
		len(template.Skills) != 1 || template.Skills[0].Content != genericSkill.Content || len(template.SkillFiles) != 0 {
		t.Fatal("project assets shadowed the active generic bundle")
	}

	staleSkill, found := assets.Skill(skill.ID)
	if !found {
		t.Fatal("synced skill package is missing")
	}
	if err := assets.PutSkillSnapshot(staleSkill, []assetstore.FileInput{{Path: "data.bin", Content: []byte{9, 1, 0}}}, false); err != nil {
		t.Fatal(err)
	}
	if files, err := skillFilesForRuntime(assets, staleSkill); err == nil || len(files) != 0 {
		t.Fatal("runtime accepted current package bytes against a stale authorized manifest")
	}
}

func newMongoExecutionCatalogFixture(t *testing.T) (context.Context, *mongo.Database) {
	t.Helper()
	raw := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	if raw == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MONGODB_URI to a local test replica set")
	}
	uri, err := url.Parse(raw)
	if err != nil || uri.Scheme != "mongodb" || uri.User != nil || uri.Path != "" && uri.Path != "/" {
		t.Fatal("runtime catalog fixture requires a local MongoDB URI without a database or credentials")
	}
	for _, seed := range strings.Split(uri.Host, ",") {
		host, _, err := net.SplitHostPort(seed)
		if err != nil || host != "127.0.0.1" {
			t.Fatal("runtime catalog fixture accepts only explicit IPv4 loopback seeds")
		}
	}
	client, err := mongo.Connect(options.Client().ApplyURI(raw).SetServerSelectionTimeout(10 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	db := client.Database("mantis_engine_catalog_" + bson.NewObjectID().Hex())
	t.Cleanup(func() {
		defer cancel()
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := db.Drop(cleanup); err != nil {
			t.Error("drop runtime catalog fixture:", err)
		}
		if err := client.Disconnect(cleanup); err != nil {
			t.Error("disconnect runtime catalog fixture:", err)
		}
	})
	if err := executionmongo.InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	return ctx, db
}
