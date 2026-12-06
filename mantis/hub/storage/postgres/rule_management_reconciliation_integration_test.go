// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"testing"

	"mantis.local/mantis/hub/storage"
)

const ruleManagementTenant = "rule-management-readback"
const ruleManagementOwner = "postgres-test-rule-management-owner"

func verifyPostgresRuleManagementReadback(t *testing.T, writer, peer *Schema) {
	t.Helper()
	if err := writer.BootstrapRuntimeOwner(t.Context(), ruleManagementTenant, ruleManagementOwner); err != nil {
		t.Fatal(err)
	}
	t.Run("variables preserve the later revision", func(t *testing.T) {
		ctx := t.Context()
		key := postgresRuleManagementProject(t, writer, "variables")
		initial, err := writer.ReadRuntimeRuleVariables(ctx, key, ruleManagementOwner)
		if err != nil {
			t.Fatal(err)
		}
		in := storage.ProjectRuleVariablesInput{Project: key.Project, Name: "Initial display name", ExpectedRevision: &initial.Revision, RequestID: "vars-first"}
		const originalVariables = `{"team":"first"}`
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.ProjectRuleVariables, error) {
			return s.writeRuntimeRuleVariablesOn(ctx, pool, key, ruleManagementOwner, in, originalVariables)
		}, func(prior storage.ProjectRuleVariables) {
			next := in
			next.ExpectedRevision, next.RequestID, next.Name = &prior.Revision, "vars-next", "New display name"
			if _, err := peer.WriteRuntimeRuleVariables(ctx, key, ruleManagementOwner, next, `{"team":"second"}`); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeRuleVariables(ctx, key, ruleManagementOwner)
		if err != nil || current.Revision != original.Revision+1 || current.Name != "New display name" || current.Variables["team"] != "second" {
			t.Fatalf("variables recovery changed the later revision: %+v, %v", current, err)
		}
		if original.Name != in.Name || original.Variables["team"] != "first" || original.Revision != initial.Revision+1 {
			t.Fatalf("unexpected original variables receipt: %+v", original)
		}
		_, err = peer.WriteRuntimeRuleVariables(ctx, key, ruleManagementOwner, in, `{"team":"different"}`)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "project.rules_changed", 2)
	})
	t.Run("delegated override preserves the later version", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
		key := postgresRuleManagementProject(t, writer, "override")
		editor, grant := postgresRuleManagementAgent(t, writer, key)
		if _, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, ruleManagementOwner, grant); err != nil {
			t.Fatal(err)
		}
		zero := 0
		in := storage.RuleOverrideInput{Project: key.Project, LogicalPath: "team.md", Target: "all",
			Body: "First project override", ExpectedVersion: &zero, RequestID: "override-first"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuleOverride, error) {
			return s.writeRuntimeRuleOverrideOn(ctx, pool, key, editor, in, false)
		}, func(prior storage.RuleOverride) {
			next := in
			next.ExpectedVersion, next.RequestID, next.Body = &prior.Version, "override-next", "Second project override"
			if _, err := peer.WriteRuntimeRuleOverride(ctx, key, ruleManagementOwner, next, false); err != nil {
				t.Fatal(err)
			}
		})
		query := storage.RuleOverrideQuery{Project: key.Project, LogicalPath: in.LogicalPath, Target: in.Target}
		current, err := peer.ReadRuntimeRuleOverride(ctx, key, ruleManagementOwner, query)
		if err != nil || current.Version != 2 || current.Body != "Second project override" || original.Version != 1 || original.Body != in.Body {
			t.Fatalf("override recovery changed the original or later result: %+v, %+v, %v", original, current, err)
		}
		wrongChannel := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelREST)
		_, err = peer.WriteRuntimeRuleOverride(wrongChannel, key, editor, in, false)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		in.Body = "Different original input"
		_, err = peer.WriteRuntimeRuleOverride(ctx, key, editor, in, false)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "project.rules_changed", 2)
	})
	t.Run("grant recovery preserves the later revocation", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
		key := postgresRuleManagementProject(t, writer, "grant")
		editor, in := postgresRuleManagementAgent(t, writer, key)
		in.RequestID = "grant-first"
		disabled := false
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuleGrant, error) {
			return s.writeRuntimeRuleGrantOn(ctx, pool, key.Tenant, ruleManagementOwner, in)
		}, func(prior storage.RuleGrant) {
			next := in
			next.Enabled, next.ExpectedVersion, next.RequestID = &disabled, &prior.Version, "grant-revoke"
			if _, err := peer.WriteRuntimeRuleGrant(ctx, key.Tenant, ruleManagementOwner, next); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ListRuntimeRuleGrants(ctx, key.Tenant, ruleManagementOwner, in.RuleGrantActor)
		if err != nil || len(current) != 1 || current[0].Enabled || current[0].Version != 2 || !original.Enabled || original.Version != 1 {
			t.Fatalf("grant recovery altered the later revocation: %+v, %+v, %v", original, current, err)
		}
		zero := 0
		_, err = peer.WriteRuntimeRuleOverride(ctx, key, editor, storage.RuleOverrideInput{
			Project: key.Project, LogicalPath: "team.md", Target: "all", ExpectedVersion: &zero, Body: "Unauthorized", RequestID: "denied",
		}, false)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		in.Enabled = &disabled
		_, err = peer.WriteRuntimeRuleGrant(ctx, key.Tenant, ruleManagementOwner, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "rule.grant_changed", 2)
	})
	t.Run("revoked override editor cannot read back the receipt", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
		key := postgresRuleManagementProject(t, writer, "override-revoked")
		editor, grant := postgresRuleManagementAgent(t, writer, key)
		enabled, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, ruleManagementOwner, grant)
		if err != nil {
			t.Fatal(err)
		}
		zero := 0
		in := storage.RuleOverrideInput{Project: key.Project, LogicalPath: "team.md", Target: "all",
			Body: "Committed override", ExpectedVersion: &zero, RequestID: "before-revocation"}
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			disabled := false
			grant.Enabled, grant.ExpectedVersion, grant.RequestID = &disabled, &enabled.Version, "revoke-editor"
			if _, err := peer.WriteRuntimeRuleGrant(ctx, key.Tenant, ruleManagementOwner, grant); err != nil {
				t.Fatal(err)
			}
		}}
		recovered, err := writer.writeRuntimeRuleOverrideOn(ctx, lost, key, editor, in, false)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		if recovered.Version != 0 || recovered.Body != "" {
			t.Fatal("readback disclosed the override after revocation")
		}
		current, err := peer.ReadRuntimeRuleOverride(ctx, key, ruleManagementOwner,
			storage.RuleOverrideQuery{Project: key.Project, LogicalPath: in.LogicalPath, Target: in.Target})
		if err != nil || current.Version != 1 || current.Body != in.Body {
			t.Fatalf("revocation changed the committed override: %+v, %v", current, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "project.rules_changed", 1)
	})
	t.Run("uncommitted variables wait for explicit retry", func(t *testing.T) {
		ctx := t.Context()
		key := postgresRuleManagementProject(t, writer, "variables-rollback")
		initial, err := writer.ReadRuntimeRuleVariables(ctx, key, ruleManagementOwner)
		if err != nil {
			t.Fatal(err)
		}
		in := storage.ProjectRuleVariablesInput{Project: key.Project, Name: "New name", ExpectedRevision: &initial.Revision, RequestID: "vars-retry"}
		const variables = `{"team":"retry"}`
		lost := runnerCommitLoss{transactionStarter: writer.pool}
		recovered, err := writer.writeRuntimeRuleVariablesOn(ctx, lost, key, ruleManagementOwner, in, variables)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if recovered.Project != "" {
			t.Fatal("readback acknowledged an uncommitted revision")
		}
		current, err := peer.ReadRuntimeRuleVariables(ctx, key, ruleManagementOwner)
		if err != nil || current.Revision != initial.Revision || current.Name != initial.Name || len(current.Variables) != len(initial.Variables) {
			t.Fatalf("readback changed variables without a receipt: %+v, %v", current, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "project.rules_changed", 0)
		saved, err := peer.WriteRuntimeRuleVariables(ctx, key, ruleManagementOwner, in, variables)
		if err != nil || saved.Revision != initial.Revision+1 || saved.Name != in.Name || saved.Variables["team"] != "retry" {
			t.Fatalf("the explicit retry did not record the new variables: %+v, %v", saved, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "project.rules_changed", 1)
	})
}

func postgresRuleManagementProject(t *testing.T, writer *Schema, name string) storage.ProjectKey {
	t.Helper()
	key := storage.ProjectKey{Tenant: ruleManagementTenant, Project: name}
	if _, err := writer.CreateRuntimeProject(t.Context(), key, ruleManagementOwner, "done"); err != nil {
		t.Fatal(err)
	}
	return key
}

func postgresRuleManagementAgent(t *testing.T, writer *Schema, key storage.ProjectKey) (string, storage.RuleGrantInput) {
	t.Helper()
	editor := "postgres-fixture-rule-editor-" + key.Project
	if _, _, err := writer.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: key, ID: key.Project,
		Name: "Rule editor", Scope: "write", OwnerCredential: ruleManagementOwner, Credential: editor}); err != nil {
		t.Fatal(err)
	}
	enabled, version := true, int64(0)
	return editor, storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{Project: key.Project, AgentID: key.Project},
		Resource: storage.ProjectRuleResource, ResourceID: key.Project, Action: storage.EditRuleOverride,
		Channel: storage.CredentialChannelMCP, Enabled: &enabled, ExpectedVersion: &version}
}
