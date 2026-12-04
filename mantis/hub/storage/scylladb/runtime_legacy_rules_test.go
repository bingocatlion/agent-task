// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaLegacyRules_SerializePublicationsAndResolveProjectVersions(t *testing.T) {
	// Given two projects and literal rule text authored by the Owner.
	db, writer, key, other := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	const legacy = "checklist"
	input := storage.RuleInput{Slug: legacy, Body: "Preserve {{ literal }} text.\r\n"}
	_, err := peer.PublishRuntimeLegacyRule(ctx, key.Tenant, testAgentBearer, input)
	assertRuntimeFault(t, err, "FORBIDDEN")
	first, err := writer.PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, input)
	if err != nil || first.Version != 1 || first.Body != input.Body || first.Author != runtimeOwner || first.Created.IsZero() {
		t.Fatalf("first legacy revision is wrong: %+v %v", first, err)
	}
	second, err := writer.PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, storage.RuleInput{Slug: "about", Body: "General project note."})
	if err != nil {
		t.Fatal(err)
	}
	three := 3
	pinned := storage.RuleBinding{Project: key.Project, Slug: legacy, Version: &first.Version, Priority: 5}
	absent := pinned
	absent.Version = &three
	_, err = peer.BindRuntimeLegacyRule(ctx, key, testOwnerBearer, absent)
	assertRuntimeFault(t, err, "NOT_FOUND")
	_, err = peer.BindRuntimeLegacyRule(ctx, key, testAgentBearer, pinned)
	assertRuntimeFault(t, err, "FORBIDDEN")
	for _, binding := range []storage.RuleBinding{pinned, {Project: key.Project, Slug: second.Slug, Priority: 5}} {
		if _, err := writer.BindRuntimeLegacyRule(ctx, key, testOwnerBearer, binding); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writer.BindRuntimeLegacyRule(ctx, other, testOwnerBearer, storage.RuleBinding{Project: other.Project, Slug: legacy}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer,
		storage.RuleSetInput{Slug: "current", Name: "Current rules", Global: true}, "{}"); err != nil {
		t.Fatal(err)
	}
	zero := 0
	if _, err := writer.WriteRuntimeRuleFile(ctx, key.Tenant, testOwnerBearer, storage.RuleFileInput{
		RuleSet: "current", LogicalPath: "new.md", Target: "all", MergeMode: "append", Body: "Follow the new standard.", ExpectedVersion: &zero},
		"[]", false); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.ReleaseRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer, storage.RuleSetReleaseInput{
		RuleSet: "current", ExpectedRelease: &zero, RequestID: "publish-current"}, "{}", strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}

	// When another Owner commit wins the conditional publication between reading the head and writing it.
	db.beforeCAS = func() {
		db.beforeCAS = nil
		middle, err := peer.PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, storage.RuleInput{Slug: legacy, Body: "Follow the peer edit."})
		if err != nil || middle.Version != 2 {
			t.Fatalf("peer did not advance exactly one version: %+v %v", middle, err)
		}
	}
	latest, err := writer.PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, storage.RuleInput{Slug: legacy, Body: "Follow the latest edit."})
	if err != nil || latest.Version != 3 {
		t.Fatalf("the retry reused or skipped a version: %+v %v", latest, err)
	}

	// Then the pin and the following binding resolve independently, before the modern blocks.
	pinView, err := peer.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, "", "", "codex")
	if err != nil || len(pinView.LegacyRules) != 2 || pinView.LegacyRules[0].Slug != "about" ||
		pinView.LegacyRules[1].Version != 1 || pinView.LegacyRules[1].Body != input.Body || len(pinView.Blocks) != 1 {
		t.Fatalf("rendering changed pinned text, tie order or modern blocks: %+v %v", pinView, err)
	}
	followView, err := peer.ReadRuntimeRuleRendering(ctx, other, testOwnerBearer, "", "", "claude")
	if err != nil || len(followView.LegacyRules) != 1 || followView.LegacyRules[0].Version != 3 ||
		followView.LegacyRules[0].Body != latest.Body {
		t.Fatalf("following project did not receive the latest text: %+v %v", followView, err)
	}
	_, err = peer.ReadRuntimeRuleReferences(ctx, other, testAgentBearer)
	assertRuntimeFault(t, err, "FORBIDDEN")
	want := []storage.RuleVersionReference{{Slug: "about", Version: 1}, {Slug: legacy, Version: 1}, {Slug: "current", Version: 1}}
	refs, err := peer.ReadRuntimeRuleReferences(ctx, key, testAgentBearer)
	if err != nil || !slices.Equal(refs, want) {
		t.Fatalf("startup references have the wrong order or version: %+v %v", refs, err)
	}
	identity, err := peer.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{})
	if err != nil || !slices.Equal(identity.RuleVersions, want[:2]) {
		t.Fatalf("identity did not preserve legacy version hints: %+v %v", identity.RuleVersions, err)
	}
	view, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(projected.Unmapped) != 0 || len(projected.LegacyRules) != 4 {
		t.Fatalf("legacy history and project bindings were not mapped: %v %v", projected.Unmapped, err)
	}
	restored := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := restored.RestoreTenantArchive(ctx, archive); err != nil {
		t.Fatal(err)
	}
	restoredPinned, err := restored.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, "", "", "codex")
	if err != nil || !slices.Equal(restoredPinned.LegacyRules, pinView.LegacyRules) {
		t.Fatalf("restored pin no longer returns the original body: %+v %v", restoredPinned.LegacyRules, err)
	}
	restoredFollow, err := restored.ReadRuntimeRuleRendering(ctx, other, testOwnerBearer, "", "", "codex")
	if err != nil || !slices.Equal(restoredFollow.LegacyRules, followView.LegacyRules) {
		t.Fatalf("restored follower no longer returns the current revision: %+v %v", restoredFollow.LegacyRules, err)
	}

	damaged, err := view.Apply(ctx, []Mutation{{Key: legacyRuleVersionKey(storage.RuleVersionReference{Slug: legacy, Version: 2}), Delete: true}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err = damaged.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchive(ctx, archive); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("archive accepted a missing historical revision: %v", err)
	}

}
