// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func NewRulePublishingTestStore() *TenantStore {
	return &TenantStore{db: newMemoryTenantBackend()}
}

func TestScyllaRuleSet_PreservesFrozenReleaseAcrossReplayAndRestore(t *testing.T) {
	db, writer, project, other := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	const slug = "quality-rules"
	created, err := writer.CreateRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, storage.RuleSetInput{
		Slug: slug, Name: "Quality rules", Global: true, DefaultVars: map[string]any{"owner": "qa"},
	}, `{"owner":"qa"}`)
	if err != nil || created.LatestRelease != 0 {
		t.Fatalf("create empty rule set: %+v %v", created, err)
	}
	first := 0
	draft := storage.RuleFileInput{RuleSet: slug, LogicalPath: "docs/AGENTS.md", Target: "all",
		MergeMode: "append", Body: "Run the unit tests.", ExpectedVersion: &first}
	if _, err := writer.WriteRuntimeRuleFile(ctx, project.Tenant, testAgentBearer, draft, "[]", false); err == nil {
		t.Fatal("an Agent without a delegated rule grant edited a draft")
	}
	if _, err := writer.WriteRuntimeRuleFile(ctx, project.Tenant, testOwnerBearer, draft, "[]", false); err != nil {
		t.Fatal(err)
	}
	view, err := peer.ReadRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, storage.RuleSetQuery{RuleSet: slug, Draft: true})
	if err != nil || len(view.Files) != 1 || view.DraftDigest == "" {
		t.Fatalf("read the current draft: %+v %v", view, err)
	}
	request := storage.RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: &first, ExpectedDraft: view.DraftDigest,
		RequestID: "freeze-reviewed", Notes: "First reviewed publication."}
	digest := strings.Repeat("a", 64)
	db.failBeforeCAS = true
	unconfirmed, err := writer.ReleaseRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, request, "{}", digest)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed.Release != 0 {
		t.Fatalf("a failure before publication returned an uncommitted version: %+v", unconfirmed)
	}
	db.loseCASReply = true
	original, err := writer.ReleaseRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, request, "{}", digest)
	if err != nil || original.Release != 1 {
		t.Fatalf("recover a publication after the CAS reply is lost: %+v %v", original, err)
	}
	second := 1
	draft.ExpectedVersion, draft.Body = &second, "Run the unit tests and the contract suite."
	if _, err := peer.WriteRuntimeRuleFile(ctx, project.Tenant, testOwnerBearer, draft, "[]", false); err != nil {
		t.Fatal(err)
	}
	stale := storage.RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: &second, ExpectedDraft: view.DraftDigest, RequestID: "stale-review"}
	_, err = peer.ReleaseRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, stale, "{}", strings.Repeat("b", 64))
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	replay, err := peer.ReleaseRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, request, "{}", digest)
	if err != nil || !reflect.DeepEqual(replay, original) {
		t.Fatalf("replay must return the frozen original response: %+v %v", replay, err)
	}
	_, err = peer.ReleaseRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, request, "{}", strings.Repeat("c", 64))
	assertRuntimeFault(t, err, "CONFLICT")
	for _, key := range []storage.ProjectKey{project, other} {
		events, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
		if err != nil || len(events.Items) != 1 || events.Items[0].Kind != "rule.released" || events.Items[0].Status != slug+"@1" {
			t.Fatalf("the first global release must append exactly one event per following project: %+v %v", events, err)
		}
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
	if err != nil || len(image.Unmapped) != 0 || len(image.RuleSets) != 1 ||
		len(image.RuleSets[0].Files) != 2 || len(image.RuleSets[0].Releases) != 1 ||
		image.RuleSets[0].Releases[0].Files[0].Version != 1 {
		t.Fatalf("archive projection did not preserve both file revisions and the frozen manifest: %v", err)
	}
	restored := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := restored.RestoreTenantArchive(ctx, archive); err != nil {
		t.Fatal(err)
	}
	frozen, err := restored.ReadRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, storage.RuleSetQuery{RuleSet: slug, Release: 1})
	if err != nil || len(frozen.Files) != 1 || frozen.Files[0].Body != view.Files[0].Body || frozen.DefaultVars["owner"] != "qa" {
		t.Fatalf("published rule file or inherited defaults changed after restore: %+v %v", frozen, err)
	}
	replay, err = restored.ReleaseRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, request, "{}", digest)
	if err != nil || !reflect.DeepEqual(replay, original) {
		t.Fatalf("restored receipt did not return the original response: %+v %v", replay, err)
	}
	broken, err := snapshot.Apply(ctx, []Mutation{{Key: runtimeRuleVersionKey(slug,
		runtimeRuleFileRef{Path: draft.LogicalPath, Target: draft.Target, Selector: "[]", Version: 1}), Delete: true}})
	if err != nil {
		t.Fatal(err)
	}
	incomplete, err := broken.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchive(ctx, incomplete); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("archive projection accepted a missing frozen rule revision: %v", err)
	}
}
