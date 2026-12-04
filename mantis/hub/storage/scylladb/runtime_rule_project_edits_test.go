// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaProjectRuleEdits_UseCurrentRevisionsAndScope(t *testing.T) {
	// Given an existing project with no rule edits and one linked repository.
	db, writer, key, other := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	ref := linkTestRepository(t, writer, key)
	zero, one, two := 0, 1, 2
	input := storage.ProjectRuleVariablesInput{Project: key.Project, Name: "Release Desk", ExpectedRevision: &zero}

	// When the Owner writes project variables and both project and repository overrides.
	vars, err := writer.WriteRuntimeRuleVariables(ctx, key, testOwnerBearer, input, `{"suite":"release"}`)
	if err != nil || vars.Revision != 1 || vars.Name != input.Name {
		t.Fatalf("cannot store project variables: %+v %v", vars, err)
	}
	_, err = peer.WriteRuntimeRuleVariables(ctx, key, testOwnerBearer, input, `{"suite":"stale"}`)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	_, err = peer.ReadRuntimeRuleVariables(ctx, key, testAgentBearer)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = peer.WriteRuntimeRuleVariables(ctx, key, testAgentBearer, input, "{}")
	assertRuntimeFault(t, err, "FORBIDDEN")
	legacy, err := peer.ReadRuntimeRuleVariables(ctx, other, testOwnerBearer)
	if err != nil || legacy.Revision != 0 || legacy.Name != other.Project || legacy.Variables == nil {
		t.Fatalf("missing variable defaults for older roots: %+v %v", legacy, err)
	}
	base := storage.RuleOverrideInput{Project: key.Project, LogicalPath: "verify.md", Target: "all", MergeMode: "append",
		Body: "Run {{ suite }} checks.", ExpectedVersion: &zero}
	query := storage.RuleOverrideQuery{Project: key.Project, LogicalPath: base.LogicalPath, Target: base.Target}
	_, err = writer.ReadRuntimeRuleOverride(ctx, key, testOwnerBearer, query)
	assertRuntimeFault(t, err, "NOT_FOUND")
	if saved, err := writer.WriteRuntimeRuleOverride(ctx, key, testOwnerBearer, base, true); err != nil || saved.Version != 1 {
		t.Fatalf("cannot store project override: %+v %v", saved, err)
	}
	foreign := base
	foreign.RepositoryID = "other-repo"
	_, err = peer.WriteRuntimeRuleOverride(ctx, key, testOwnerBearer, foreign, false)
	assertRuntimeFault(t, err, "NOT_FOUND")
	repo := base
	repo.RepositoryID, repo.MergeMode, repo.Body = ref.RepositoryID, "remove", ""
	if saved, err := peer.WriteRuntimeRuleOverride(ctx, key, testOwnerBearer, repo, false); err != nil || saved.Version != 1 {
		t.Fatalf("cannot store repository removal: %+v %v", saved, err)
	}

	// Then an Agent can render the rules but cannot edit or inspect the override record.
	projectView, err := peer.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, "", "", "codex")
	if err != nil || projectView.Variables.Variables["suite"] != "release" || len(projectView.Blocks) != 1 ||
		projectView.Blocks[0].File.Body != base.Body || !projectView.Blocks[0].File.Template || projectView.Blocks[0].Layer != 3 {
		t.Fatalf("wrong project rule inputs: %+v %v", projectView, err)
	}
	repoView, err := peer.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, ref.RepositoryID, "", "codex")
	if err != nil || len(repoView.Blocks) != 2 ||
		repoView.Blocks[1].Selection.RepositoryID != ref.RepositoryID || repoView.Blocks[1].File.MergeMode != "remove" {
		t.Fatalf("repository removal missing or unordered: %+v %v", repoView, err)
	}
	_, err = peer.ReadRuntimeRuleOverride(ctx, key, testAgentBearer, query)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = peer.WriteRuntimeRuleOverride(ctx, key, testAgentBearer, base, false)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = peer.WriteRuntimeRuleOverride(ctx, key, testOwnerBearer, base, false)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")

	base.ExpectedVersion, base.Body, base.MergeMode = &one, "Do not run the legacy suite.", "replace"
	if saved, err := writer.WriteRuntimeRuleOverride(ctx, key, testOwnerBearer, base, false); err != nil || saved.Version != two {
		t.Fatalf("cannot replace current override: %+v %v", saved, err)
	}
	got, err := peer.ReadRuntimeRuleOverride(ctx, key, testOwnerBearer, query)
	if err != nil || got.Version != two || got.ExpectedVersion == nil || *got.ExpectedVersion != two || got.Body != base.Body {
		t.Fatalf("could not inspect the new override version: %+v %v", got, err)
	}
	management, err := peer.ReadRuntimeRuleManagement(ctx, key, testOwnerBearer, ref.RepositoryID)
	expected := []storage.RuleOverrideKey{{RepositoryID: ref.RepositoryID, LogicalPath: base.LogicalPath, Target: "all", Version: 1}}
	if err != nil || !management.CanEditOverrides || management.Variables == nil || management.Variables.Revision != 1 ||
		!slices.Equal(management.Overrides, expected) {
		t.Fatalf("wrong repository management state: %+v %v", management, err)
	}
	agentState, err := peer.ReadRuntimeRuleManagement(ctx, key, testAgentBearer, ref.RepositoryID)
	if err != nil || agentState.CanEditOverrides || agentState.Variables != nil || len(agentState.Overrides) != 0 {
		t.Fatalf("agent received override management data: %+v %v", agentState, err)
	}
	events, err := writer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	var statuses []string
	for _, e := range events.Items {
		if e.Kind == "project.rules_changed" {
			statuses = append(statuses, e.Status)
		}
	}
	if !slices.Equal(statuses, []string{"variables", "verify.md", "verify.md", "verify.md"}) {
		t.Fatalf("wrong rule edit event history: %v", statuses)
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
	if err != nil || len(image.Unmapped) != 0 {
		t.Fatalf("rule edits were not mapped into the archive: %v %v", image.Unmapped, err)
	}
	restored := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := restored.RestoreTenantArchive(ctx, archive); err != nil {
		t.Fatal(err)
	}
	gotVars, err := restored.ReadRuntimeRuleVariables(ctx, key, testOwnerBearer)
	if err != nil || gotVars.Revision != 1 || gotVars.Name != input.Name || gotVars.Variables["suite"] != "release" {
		t.Fatalf("restore lost project variables: %+v %v", gotVars, err)
	}
	restoredView, err := restored.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, ref.RepositoryID, "", "cursor")
	if err != nil || len(restoredView.Blocks) != 2 || restoredView.Blocks[0].File.Body != base.Body ||
		restoredView.Blocks[1].File.MergeMode != "remove" {
		t.Fatalf("restore lost the replacement or repository removal: %+v %v", restoredView, err)
	}

	expected[0].Version = 2
	damaged, err := json.Marshal(expected)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err = snapshot.Apply(ctx, []Mutation{{Key: ruleOverrideIndexKey(key.Project, ref.RepositoryID), Value: damaged}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err = snapshot.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchive(ctx, archive); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("an inconsistent override version was accepted for migration: %v", err)
	}

}
