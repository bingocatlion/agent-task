// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"slices"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaRuleRendering_UsesTaskRepositoryAndAuthorizedLayers(t *testing.T) {
	// Given two scoped releases, a repository-bound task, and a restricted default branch.
	db, writer, key, other := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	ref := linkTestRepository(t, writer, key)
	branch := storage.RepositoryBranch{Name: "private-main", Commit: strings.Repeat("a", 40)}
	if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	policy := storage.RuntimeRefPolicy{Mode: "restricted"}
	if _, err := writer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, policy); err != nil {
		t.Fatal(err)
	}
	in := checklistImport(t, key, "repo-change", "- [ ] 1.1 Read verification rules\n", false)
	in.RepositoryID, in.Digest = ref.RepositoryID, strings.Repeat("b", 64)
	if _, err := writer.ImportRuntimePlan(ctx, in); err != nil {
		t.Fatal(err)
	}
	batch := taskBatch(key, testOwnerBearer, "repo-labels")
	batch.Change = in.Change
	batch.Drafts[0].Labels = []string{"incident"}
	tasks, err := writer.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("create labeled task: %+v %v", tasks, err)
	}
	unrelated, err := writer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "foreign-rule-task"))
	if err != nil || len(unrelated) != 1 {
		t.Fatalf("create foreign task: %+v %v", unrelated, err)
	}
	publish := func(slug string, global bool, request, defaults string, files ...storage.RuleFileInput) {
		t.Helper()
		if _, err := writer.CreateRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer,
			storage.RuleSetInput{Slug: slug, Name: slug, Global: global}, defaults); err != nil {
			t.Fatal(err)
		}
		zero := 0
		for _, file := range files {
			file.RuleSet, file.ExpectedVersion, file.MergeMode = slug, &zero, "append"
			if _, err := writer.WriteRuntimeRuleFile(ctx, key.Tenant, testOwnerBearer, file,
				encodeRuntimeRuleSelector(file.AppliesToLabels), false); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := writer.ReleaseRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer,
			storage.RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: &zero, RequestID: request}, "{}", strings.Repeat("c", 64)); err != nil {
			t.Fatal(err)
		}
	}
	publish("general", true, "general-release", `{"suite":"basic"}`,
		storage.RuleFileInput{LogicalPath: "work.md", Target: "all", Body: "Global baseline"},
		storage.RuleFileInput{LogicalPath: "work.md", Target: "codex", Body: "Codex checklist"},
		storage.RuleFileInput{LogicalPath: "work.md", Target: "claude", Body: "Claude checklist"},
		storage.RuleFileInput{LogicalPath: "work.md", Target: "all", Body: "Triage current incident", AppliesToLabels: []string{"incident"}},
		storage.RuleFileInput{LogicalPath: "work.md", Target: "all", Body: "Triage different issue", AppliesToLabels: []string{"other"}})
	publish("repository", false, "repository-release", "{}",
		storage.RuleFileInput{LogicalPath: "work.md", Target: "all", Body: "Repository baseline"})
	if _, err := writer.SetRuntimeRuleBinding(ctx, key.Tenant, testOwnerBearer,
		storage.RuleSetBinding{Project: key.Project, RepositoryID: ref.RepositoryID, RuleSet: "repository"}, false); err != nil {
		t.Fatal(err)
	}

	// When the peer reads rules using only the Agent credential and issued task ID.
	rendered, err := peer.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, "", tasks[0].ID, "codex")
	if err != nil {
		t.Fatal(err)
	}
	bodies := func(r storage.RuntimeRuleRendering) []string {
		out := make([]string, 0, len(r.Blocks))
		for _, part := range r.Blocks {
			out = append(out, part.File.Body)
		}
		return out
	}

	// Then general, repository, client, and matching task blocks are ordered, while the private branch is hidden.
	if got := bodies(rendered); !slices.Equal(got, []string{"Global baseline", "Repository baseline", "Codex checklist", "Triage current incident"}) ||
		rendered.DefaultBranch != "" || rendered.Variables.Name != key.Project || rendered.Blocks[0].Defaults != `{"suite":"basic"}` ||
		rendered.Blocks[1].Layer != 2 || rendered.Blocks[1].Selection.RepositoryID != ref.RepositoryID {
		t.Fatalf("wrong task rule context: blocks=%q branch=%q name=%q", got, rendered.DefaultBranch, rendered.Variables.Name)
	}
	if flat, err := peer.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, ref.RepositoryID, "", "claude"); err != nil ||
		!slices.Equal(bodies(flat), []string{"Global baseline", "Repository baseline", "Claude checklist"}) {
		t.Fatalf("repository rules without a task: %q %v", bodies(flat), err)
	}
	_, err = peer.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, "another-repo", tasks[0].ID, "codex")
	assertRuntimeFault(t, err, "VALIDATION")
	_, err = peer.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, "", unrelated[0].ID, "codex")
	assertRuntimeFault(t, err, "NOT_FOUND")
	_, err = peer.ReadRuntimeRuleRendering(ctx, other, testAgentBearer, "", unrelated[0].ID, "codex")
	assertRuntimeFault(t, err, "FORBIDDEN")

	policy.Version = 1
	policy.Grants = map[string][]string{"agent": {branch.Name}}
	if _, err := writer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, policy); err != nil {
		t.Fatal(err)
	}
	allowed, err := peer.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, "", tasks[0].ID, "codex")
	if err != nil || allowed.DefaultBranch != branch.Name {
		t.Fatalf("visible default branch missing from current rendering: %q %v", allowed.DefaultBranch, err)
	}
}
