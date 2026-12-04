// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func testRuleSyncManifest(_ context.Context, scope storage.RuleSyncScope, selected storage.RuntimeRuleRendering) (string, error) {
	body := scope.Target + scope.ClaudeMode
	for _, rule := range selected.LegacyRules {
		body += rule.Body
	}
	return contentRef([]byte(body)), nil
}

func TestScyllaRuleSync_ConfirmsCurrentFilesAndReplaysOriginalReceipt(t *testing.T) {
	db, store, key, other := runtimeFixture(t)
	backend, ok := any(store).(storage.RuntimeRuleWorkspaces)
	if !ok {
		t.Fatal("ScyllaDB must expose the workspace rule sync contract")
	}
	ctx := t.Context()
	legacy := storage.RuleInput{Slug: "checklist", Body: "Before"}
	if _, err := store.PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, legacy); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindRuntimeLegacyRule(ctx, key, testOwnerBearer, storage.RuleBinding{Project: key.Project, Slug: legacy.Slug}); err != nil {
		t.Fatal(err)
	}
	scope := storage.RuleSyncScope{Project: key.Project, Machine: "build-mac", WorkspaceID: strings.Repeat("a", 64), Target: "claude", ClaudeMode: "inline"}
	status, err := backend.ReadRuntimeRuleSync(ctx, key, testAgentBearer, scope, testRuleSyncManifest)
	if err != nil || status.State != "unreported" || !status.CanReport || status.Receipt != nil || status.CurrentDigest == "" {
		t.Fatalf("unexpected initial status: %+v %v", status, err)
	}
	zero, one := int64(0), int64(1)
	first := storage.RuleSyncReport{RuleSyncScope: scope, ExpectedRevision: &zero, RequestID: "first-sync", ManifestDigest: status.CurrentDigest}
	db.failBeforeCAS = true
	_, err = backend.WriteRuntimeRuleSync(ctx, key, testAgentBearer, first, testRuleSyncManifest)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	pending, err := backend.ListRuntimeRuleSyncReceipts(ctx, key, testOwnerBearer)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pre-commit failure leaked a workspace receipt: %+v %v", pending, err)
	}
	db.loseCASReply = true
	saved, err := backend.WriteRuntimeRuleSync(ctx, key, testAgentBearer, first, testRuleSyncManifest)
	if err != nil || saved.Revision != 1 || saved.RequestID != first.RequestID || saved.Principal != "agent" {
		t.Fatalf("lost acknowledgment did not recover the result: %+v %v", saved, err)
	}
	db.beforeCAS = func() {
		db.beforeCAS = nil
		legacy.Body = "After"
		if _, err := (&TenantStore{db: db}).PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, legacy); err != nil {
			t.Fatal(err)
		}
	}
	second := first
	second.ExpectedRevision, second.RequestID = &one, "next-sync"
	_, err = backend.WriteRuntimeRuleSync(ctx, key, testAgentBearer, second, testRuleSyncManifest)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	drifted, err := backend.ListRuntimeRuleSyncStatuses(ctx, key, testOwnerBearer, testRuleSyncManifest)
	if err != nil || len(drifted) != 1 || drifted[0].State != "out_of_date" || drifted[0].Receipt != saved {
		t.Fatalf("owner did not see drift: %+v %v", drifted, err)
	}
	second.ClaudeMode = "import"
	now, err := backend.ReadRuntimeRuleSync(ctx, key, testAgentBearer, second.RuleSyncScope, testRuleSyncManifest)
	if err != nil || now.State != "out_of_date" || now.Receipt == nil || now.Receipt.Revision != 1 || now.CurrentDigest == saved.ManifestDigest {
		t.Fatalf("mode changes must share the workspace revision: %+v %v", now, err)
	}
	second.ManifestDigest = now.CurrentDigest
	latest, err := backend.WriteRuntimeRuleSync(ctx, key, testAgentBearer, second, testRuleSyncManifest)
	if err != nil || latest.Revision != 2 || latest.ClaudeMode != "import" {
		t.Fatalf("latest workspace receipt: %+v %v", latest, err)
	}
	replayed, err := backend.WriteRuntimeRuleSync(ctx, key, testAgentBearer, first, func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
		t.Fatal("exact replay must precede rendering")
		return "", nil
	})
	if err != nil || replayed != saved {
		t.Fatalf("original response changed: %+v %v", replayed, err)
	}
	first.ManifestDigest = latest.ManifestDigest
	_, err = backend.WriteRuntimeRuleSync(ctx, key, testAgentBearer, first, testRuleSyncManifest)
	assertRuntimeFault(t, err, "CONFLICT")
	_, err = backend.ReadRuntimeRuleSync(ctx, other, testAgentBearer, scope, testRuleSyncManifest)
	assertRuntimeFault(t, err, "VALIDATION")
	page, err := store.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, event := range page.Items {
		if event.Kind == "rule.synced" {
			count++
		}
	}
	if count != 2 {
		t.Fatalf("expected exactly two committed sync events, got %d", count)
	}
}

func TestScyllaRuleSync_OverviewUsesReporterAccessAndRestoresHistory(t *testing.T) {
	db, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	repo := linkTestRepository(t, store, key)
	if _, err := store.PublishRuntimeBranchInventory(ctx, repo, testOwnerBearer, 0, "main",
		[]storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}, {Name: "dev", Commit: strings.Repeat("b", 40)}}); err != nil {
		t.Fatal(err)
	}
	render := func(_ context.Context, _ storage.RuleSyncScope, selected storage.RuntimeRuleRendering) (string, error) {
		if selected.DefaultBranch == "" {
			return "", nil
		}
		return contentRef([]byte(selected.DefaultBranch)), nil
	}
	scope := storage.RuleSyncScope{Project: key.Project, RepositoryID: repo.RepositoryID, Machine: "shared",
		WorkspaceID: strings.Repeat("b", 64), Target: "codex"}
	zero := int64(0)
	report := storage.RuleSyncReport{RuleSyncScope: scope, ExpectedRevision: &zero, RequestID: "same-request-id",
		ManifestDigest: contentRef([]byte("main"))}
	agentReceipt, err := store.WriteRuntimeRuleSync(ctx, key, testAgentBearer, report, render)
	if err != nil {
		t.Fatal(err)
	}
	ownerReceipt, err := store.WriteRuntimeRuleSync(ctx, key, testOwnerBearer, report, render)
	if err != nil {
		t.Fatal(err)
	}
	agentView, err := store.ListRuntimeRuleSyncReceipts(ctx, key, testAgentBearer)
	if err != nil || len(agentView) != 1 || agentView[0] != agentReceipt {
		t.Fatalf("agent view included another principal's same workspace: %+v %v", agentView, err)
	}
	if _, err := store.ReplaceRuntimeRefPolicy(ctx, repo, testOwnerBearer,
		storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{"agent": {"dev"}}}); err != nil {
		t.Fatal(err)
	}
	overview, err := store.ListRuntimeRuleSyncStatuses(ctx, key, testOwnerBearer, render)
	if err != nil || len(overview) != 2 {
		t.Fatalf("owner could not see both reporters: %+v %v", overview, err)
	}
	states := map[string]string{overview[0].Receipt.Principal: overview[0].State, overview[1].Receipt.Principal: overview[1].State}
	if states[agentReceipt.Principal] != "unavailable" || states[ownerReceipt.Principal] != "current" {
		t.Fatalf("overview used the viewer's ref policy instead of the reporter's: %+v", states)
	}

	archive := runtimeExecutionTestArchive(t, store, key)
	projection, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(projection.Unmapped) > 0 || len(projection.RuleSyncStates) != 2 || len(projection.RuleSyncReceipts) != 2 {
		t.Fatalf("archive omitted workspace authority or history: %+v %v", projection.RuleSyncStates, err)
	}
	destination := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := destination.RestoreTenantArchive(ctx, archive); err != nil {
		t.Fatal(err)
	}
	replay, err := destination.WriteRuntimeRuleSync(ctx, key, testAgentBearer, report, render)
	if err != nil || replay != agentReceipt {
		t.Fatalf("restored backend did not replay the original result: %+v %v", replay, err)
	}

	// A real winning revocation fences a new request planned on the old root.
	db.beforeCAS = func() {
		db.beforeCAS = nil
		if err := (&TenantStore{db: db}).RevokeRuntimeAgent(ctx, key.Tenant, testOwnerBearer, "agent"); err != nil {
			t.Fatal(err)
		}
	}
	newScope := report
	newScope.RepositoryID, newScope.RequestID = "", "racing-revocation"
	stillValid := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
		return report.ManifestDigest, nil
	}
	_, err = store.WriteRuntimeRuleSync(ctx, key, testAgentBearer, newScope, stillValid)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	_, err = store.WriteRuntimeRuleSync(ctx, key, testAgentBearer, report, render)
	assertRuntimeFault(t, err, "UNAUTHORIZED")

	// The tenant tree can be internally valid even when a business receipt is missing.
	view, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	damaged, err := view.Apply(ctx, []Mutation{{
		Key: ruleSyncReceiptKey(key.Project, agentReceipt.Principal, report.RequestID), Delete: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	missing, err := damaged.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchive(ctx, missing); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("archive accepted a workspace without the original command receipt: %v", err)
	}
}
