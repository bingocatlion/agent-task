// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"slices"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaRuleBinding_PinsTheVisibleVersionAndNotifiesFollowingScopes(t *testing.T) {
	db, writer, project, other := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	ref := linkTestRepository(t, writer, project)
	const slug = "team-rules"
	if _, err := writer.CreateRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer,
		storage.RuleSetInput{Slug: slug, Name: "Team rules", Global: true}, "{}"); err != nil {
		t.Fatal(err)
	}
	publish := func(version int, notes, digest string) {
		t.Helper()
		in := storage.RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: &version, RequestID: digest[:8], Notes: notes}
		saved, err := writer.ReleaseRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, in, "{}", digest)
		if err != nil || saved.Release != version+1 {
			t.Fatalf("publish expected revision %d: %+v %v", version+1, saved, err)
		}
	}
	write := func(prior int, path, body string, labels []string) {
		t.Helper()
		in := storage.RuleFileInput{RuleSet: slug, LogicalPath: path, Target: "all", MergeMode: "append",
			Body: body, ExpectedVersion: &prior, AppliesToLabels: labels}
		if _, err := writer.WriteRuntimeRuleFile(ctx, project.Tenant, testOwnerBearer, in, encodeRuntimeRuleSelector(labels), false); err != nil {
			t.Fatal(err)
		}
	}
	write(0, "AGENTS.md", "Build policy v1", nil)
	write(0, "incident.md", "Rules for labeled tasks", []string{"incident"})
	publish(0, "Original rules", strings.Repeat("a", 64))
	v1 := 1
	pinned := storage.RuleSetBinding{Project: project.Project, RuleSet: slug, PinnedRelease: &v1, Priority: 7,
		Expected: &storage.RuleSetBindingExpectation{}}
	if _, err := peer.SetRuntimeRuleBinding(ctx, project.Tenant, testOwnerBearer, pinned, false); err != nil {
		t.Fatal(err)
	}
	_, err := writer.SetRuntimeRuleBinding(ctx, project.Tenant, testOwnerBearer, pinned, false)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	repo := storage.RuleSetBinding{Project: project.Project, RepositoryID: ref.RepositoryID, RuleSet: slug, Priority: 9}
	if _, err := writer.SetRuntimeRuleBinding(ctx, project.Tenant, testOwnerBearer, repo, false); err != nil {
		t.Fatal(err)
	}
	compare := func(store *TenantStore, scope storage.RuleSetScope, expected int, body string) {
		t.Helper()
		current, err := store.ReadRuntimeRuleSet(ctx, project.Tenant, testAgentBearer, storage.RuleSetQuery{RuleSetScope: scope, RuleSet: slug})
		if err != nil || current.Release != expected || len(current.Files) != 1 || current.Files[0].Body != body {
			t.Fatalf("effective release at %+v: %+v %v", scope, current, err)
		}
	}
	projectScope := storage.RuleSetScope{Project: project.Project}
	repoScope := storage.RuleSetScope{Project: project.Project, RepositoryID: ref.RepositoryID}
	write(1, "AGENTS.md", "Build policy v2", nil)
	publish(1, "Repository follows the new release", strings.Repeat("b", 64))
	compare(peer, projectScope, 1, "Build policy v1")
	compare(peer, repoScope, 2, "Build policy v2")
	_, err = peer.ReadRuntimeRuleSet(ctx, project.Tenant, testAgentBearer, storage.RuleSetQuery{RuleSetScope: projectScope, RuleSet: slug, Release: 2})
	assertRuntimeFault(t, err, "NOT_FOUND")
	_, err = peer.ListRuntimeRuleSets(ctx, project.Tenant, testAgentBearer, storage.RuleSetScope{Project: other.Project})
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = peer.ListRuntimeRuleSets(ctx, project.Tenant, testAgentBearer, storage.RuleSetScope{Project: other.Project, RepositoryID: ref.RepositoryID})
	assertRuntimeFault(t, err, "FORBIDDEN")
	selections, err := peer.ListRuntimeRuleSets(ctx, project.Tenant, testAgentBearer, repoScope)
	if err != nil || len(selections) != 2 || selections[0].RepositoryID != "" || selections[0].Priority != 7 ||
		selections[1].RepositoryID != ref.RepositoryID || selections[1].Priority != 9 {
		t.Fatalf("rule selection layers are not ordered: %+v %v", selections, err)
	}
	snapshot, err := writer.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := snapshot.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(image.Unmapped) != 0 {
		t.Fatalf("archive must map the project pin and repository follower: %v %v", image.Unmapped, err)
	}
	restored := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := restored.RestoreTenantArchive(ctx, archive); err != nil {
		t.Fatal(err)
	}
	compare(restored, projectScope, 1, "Build policy v1")
	compare(restored, repoScope, 2, "Build policy v2")

	repo.Expected = &storage.RuleSetBindingExpectation{Exists: true, Priority: 9}
	if _, err := writer.SetRuntimeRuleBinding(ctx, project.Tenant, testOwnerBearer, repo, true); err != nil {
		t.Fatal(err)
	}
	compare(peer, repoScope, 1, "Build policy v1")
	publish(2, "Only the other project follows this release", strings.Repeat("c", 64))
	events := func(key storage.ProjectKey) []storage.RuntimeProjectEvent {
		t.Helper()
		page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
		if err != nil {
			t.Fatal(err)
		}
		return page.Items
	}
	published := func(items []storage.RuntimeProjectEvent, release string) bool {
		return slices.ContainsFunc(items, func(item storage.RuntimeProjectEvent) bool {
			return item.Kind == "rule.released" && item.Status == slug+"@"+release
		})
	}
	if !published(events(project), "2") || published(events(project), "3") || !published(events(other), "3") {
		t.Fatal("project notifications were not restricted to scopes following the release")
	}
}
