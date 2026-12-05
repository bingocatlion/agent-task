//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesRuleCommandsAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	cursor := liveProjectCursor(t, peer, project)
	advance := func(label string) func() error {
		return func() error {
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, label)); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
	}
	zero, one, two := 0, 1, 2
	yes, no, firstGrant, secondGrant := true, false, int64(0), int64(1)
	set := storage.RuleSetInput{Slug: "quality", Name: "Quality rules", RequestID: "create-set"}
	create := func(s *TenantStore) (storage.RuleSet, error) {
		return s.CreateRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, set, `{"suite":"unit"}`)
	}
	faults.failBefore = context.DeadlineExceeded
	_, err := create(writer)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	query := storage.RuleSetQuery{RuleSet: set.Slug, Draft: true}
	_, err = peer.ReadRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, query)
	assertRuntimeFault(t, err, "NOT_FOUND")
	faults.interruptResult = advance("after-create")
	created := requireRuntimeCommandReceipt(t, writer, peer, "rule set creation", create)
	if created.CreatedAt.IsZero() || created.DefaultVars["suite"] != "unit" {
		t.Fatalf("rule set receipt lost its original metadata: %+v", created)
	}
	set.Name = "Same ID, new title"
	_, err = create(peer)
	assertRuntimeFault(t, err, "CONFLICT")

	grant := storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{Project: project.Project, AgentID: "agent"},
		Resource: storage.RuleSetResource, ResourceID: set.Slug, Action: storage.EditRuleDraft,
		Channel: storage.CredentialChannelMCP, ExpectedVersion: &firstGrant, Enabled: &yes, RequestID: "grant-agent"}
	delegate := func(s *TenantStore) (storage.RuleGrant, error) {
		return s.WriteRuntimeRuleGrant(ctx, project.Tenant, testOwnerBearer, grant)
	}
	faults.interruptResult = advance("after-grant")
	if got := requireRuntimeCommandReceipt(t, writer, peer, "rule delegate", delegate); !got.Enabled || got.Version != 1 {
		t.Fatalf("rule grant receipt lost its original decision: %+v", got)
	}

	draft := storage.RuleFileInput{RuleSet: set.Slug, LogicalPath: "AGENTS.md", Target: "all", MergeMode: "append",
		ExpectedVersion: &zero, Body: "Run unit checks.", RequestID: "draft-first"}
	edit := func(s *TenantStore) (storage.RuleFileVersion, error) {
		return s.WriteRuntimeRuleFile(mcp, project.Tenant, testAgentBearer, draft, "[]", false)
	}
	newerDraft := draft
	newerDraft.ExpectedVersion, newerDraft.Body, newerDraft.RequestID = &one, "Run contract checks.", ""
	faults.interruptResult = func() error {
		if _, err := peer.WriteRuntimeRuleFile(ctx, project.Tenant, testOwnerBearer, newerDraft, "[]", false); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	if got := requireRuntimeCommandReceipt(t, writer, peer, "delegated draft", edit); got.Version != 1 || got.Author != "agent" {
		t.Fatalf("delegated draft receipt lost its original author or version: %+v", got)
	}
	_, err = peer.WriteRuntimeRuleFile(rest, project.Tenant, testAgentBearer, draft, "[]", false)
	assertRuntimeFault(t, err, "FORBIDDEN")
	view, err := peer.ReadRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, query)
	if err != nil || len(view.Files) != 1 || view.Files[0].Version != 2 || view.Files[0].Body != newerDraft.Body {
		t.Fatalf("the current draft changed during replay: %v", err)
	}

	input := storage.ProjectRuleVariablesInput{Project: project.Project, ExpectedRevision: &zero, RequestID: "variables-first"}
	variables := func(s *TenantStore) (storage.ProjectRuleVariables, error) {
		return s.WriteRuntimeRuleVariables(ctx, project, testOwnerBearer, input, `{"suite":"unit"}`)
	}
	faults.interruptResult = func() error {
		newer := input
		newer.ExpectedRevision, newer.RequestID = &one, "variables-next"
		if _, err := peer.WriteRuntimeRuleVariables(ctx, project, testOwnerBearer, newer, `{"suite":"contract"}`); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	if got := requireRuntimeCommandReceipt(t, writer, peer, "project variables", variables); got.Revision != 1 || got.Variables["suite"] != "unit" {
		t.Fatalf("variables receipt lost its original revision or value: %+v", got)
	}
	current, err := peer.ReadRuntimeRuleVariables(ctx, project, testOwnerBearer)
	if err != nil || current.Revision != 2 || current.Variables["suite"] != "contract" {
		t.Fatalf("replay replaced current project variables: %+v (%v)", current, err)
	}

	override := storage.RuleOverrideInput{Project: project.Project, LogicalPath: "verify.md", Target: "all", MergeMode: "append",
		Body: "Run {{ suite }} checks.", ExpectedVersion: &zero, RequestID: "override-first"}
	overrideRule := func(s *TenantStore) (storage.RuleOverride, error) {
		return s.WriteRuntimeRuleOverride(ctx, project, testOwnerBearer, override, true)
	}
	faults.interruptResult = advance("after-override")
	if got := requireRuntimeCommandReceipt(t, writer, peer, "rule override", overrideRule); got.Version != 1 || got.Template == nil || !*got.Template {
		t.Fatalf("override receipt lost its version or template mode: %+v", got)
	}

	if _, err := peer.ReleaseRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, storage.RuleSetReleaseInput{RuleSet: set.Slug,
		ExpectedRelease: &zero, ExpectedDraft: view.DraftDigest, RequestID: "release-first"}, "{}", strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	binding := storage.RuleSetBinding{Project: project.Project, RuleSet: set.Slug, RequestID: "bind-project"}
	bind := func(s *TenantStore) (storage.RuleSetBinding, error) {
		return s.SetRuntimeRuleBinding(ctx, project.Tenant, testOwnerBearer, binding, false)
	}
	faults.interruptResult = func() error {
		removed := binding
		removed.RequestID = "remove-project-binding"
		if _, err := peer.SetRuntimeRuleBinding(ctx, project.Tenant, testOwnerBearer, removed, true); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	requireRuntimeCommandReceipt(t, writer, peer, "project rule binding", bind)
	refs, err := peer.ReadRuntimeRuleReferences(ctx, project, testOwnerBearer)
	if err != nil || len(refs) != 0 {
		t.Fatalf("replay restored a removed project binding: %+v (%v)", refs, err)
	}

	legacy := storage.RuleInput{Slug: "legacy-quality", Body: "Do the baseline checks.", RequestID: "legacy-first"}
	publish := func(s *TenantStore) (storage.Rule, error) {
		return s.PublishRuntimeLegacyRule(ctx, project.Tenant, testOwnerBearer, legacy)
	}
	faults.interruptResult = func() error {
		newer := storage.RuleInput{Slug: legacy.Slug, Body: "Do the updated checks."}
		if _, err := peer.PublishRuntimeLegacyRule(ctx, project.Tenant, testOwnerBearer, newer); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	if got := requireRuntimeCommandReceipt(t, writer, peer, "legacy publication", publish); got.Version != 1 || got.Body != legacy.Body {
		t.Fatalf("legacy receipt lost the original version: %+v", got)
	}
	legacyBinding := storage.RuleBinding{Project: project.Project, Slug: legacy.Slug, Version: &one, RequestID: "pin-legacy"}
	pin := func(s *TenantStore) (storage.RuleBinding, error) {
		return s.BindRuntimeLegacyRule(ctx, project, testOwnerBearer, legacyBinding)
	}
	faults.interruptResult = func() error {
		follow := storage.RuleBinding{Project: project.Project, Slug: legacy.Slug, RequestID: "follow-legacy"}
		if _, err := peer.BindRuntimeLegacyRule(ctx, project, testOwnerBearer, follow); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	if got := requireRuntimeCommandReceipt(t, writer, peer, "legacy pin", pin); got.Version == nil || *got.Version != 1 {
		t.Fatalf("legacy binding receipt lost its pinned version: %+v", got)
	}
	refs, err = peer.ReadRuntimeRuleReferences(ctx, project, testOwnerBearer)
	if err != nil || len(refs) != 1 || refs[0].Slug != legacy.Slug || refs[0].Version != 2 {
		t.Fatalf("legacy replay did not preserve the current follow policy: %+v (%v)", refs, err)
	}

	draft.ExpectedVersion, draft.Body, draft.RequestID = &two, "Record the latest result.", "draft-before-revoke"
	faults.interruptResult = func() error {
		grant.Enabled, grant.ExpectedVersion, grant.RequestID = &no, &secondGrant, "revoke-agent"
		if _, err := delegate(peer); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	_, err = edit(writer)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = edit(peer)
	assertRuntimeFault(t, err, "FORBIDDEN")
	view, err = peer.ReadRuntimeRuleSet(ctx, project.Tenant, testOwnerBearer, query)
	if err != nil || len(view.Files) != 1 || view.Files[0].Version != 3 || view.Files[0].Body != draft.Body {
		t.Fatalf("authorization at recovery changed the committed draft: %v", err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, event := range page.Items {
		kinds = append(kinds, event.Kind)
	}
	want := []string{"rule.grant_changed", "rule.draft_changed", "project.rules_changed", "project.rules_changed",
		"project.rules_changed", "project.rules_changed", "project.rules_changed", "rule.draft_changed", "rule.grant_changed"}
	if !reflect.DeepEqual(kinds, want) {
		t.Fatalf("rule command replay changed project events: %v, want %v", kinds, want)
	}
	t.Log("Eight original rule responses recovered after native CQL reply loss, nine expected events, revoked Agent refused")
}
