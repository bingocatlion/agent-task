// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

const legacySyncTenant = "legacy-rule-readback"
const legacySyncOwner = "postgres-legacy-rule-readback-owner"

func verifyPostgresLegacyRuleSyncReadback(t *testing.T, writer, peer *Schema) {
	t.Helper()
	if err := writer.BootstrapRuntimeOwner(t.Context(), legacySyncTenant, legacySyncOwner); err != nil {
		t.Fatal(err)
	}
	t.Run("workspace sync recovers the committed receipt while the project is write locked", func(t *testing.T) {
		key := postgresLegacySyncProject(t, writer, "workspace-locked")
		agent := postgresLegacySyncAgent(t, writer, key)
		input := postgresLegacySyncReport(t, writer, key, agent)
		var release func()
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			release = holdProjectDuringLeaseReadback(t, peer, key)
		}}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		original, err := writer.writeRuntimeRuleSyncOn(ctx, lost, key, agent, input, postgresLegacySyncManifest)
		if err != nil || original.Revision != 1 || original.RequestID != input.RequestID || original.SyncedAt.IsZero() {
			t.Fatalf("could not recover the committed sync under the project lock: %v", err)
		}
		unexpectedRender := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
			t.Error("committed sync readback rendered the current rules")
			return "", errors.New("unexpected render during sync replay")
		}
		replayed, err := peer.WriteRuntimeRuleSync(ctx, key, agent, input, unexpectedRender)
		if err != nil || replayed != original {
			t.Fatalf("explicit retry did not return the committed sync: %v", err)
		}
		changed := input
		changed.ExpectedRevision = &original.Revision
		_, err = peer.WriteRuntimeRuleSync(ctx, key, agent, changed, unexpectedRender)
		assertPostgresReviewFault(t, err, "CONFLICT")

		changed.RequestID = "sync-new"
		_, err = peer.WriteRuntimeRuleSync(ctx, key, agent, changed, unexpectedRender)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a new sync should have waited for the project lock: %v", err)
		}
		release()
		assertPostgresReadbackEvents(t, peer, key, "rule.synced", 1)
	})
	t.Run("legacy publication preserves later revision", func(t *testing.T) {
		ctx := t.Context()
		key := postgresLegacySyncProject(t, writer, "legacy-publish")
		in := storage.RuleInput{Slug: "published-rule", Body: "First literal rule", RequestID: "publish-first"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.Rule, error) {
			return s.publishRuntimeLegacyRuleOn(ctx, pool, key.Tenant, legacySyncOwner, in)
		}, func(prior storage.Rule) {
			postgresPublishLegacyRule(t, peer, in.Slug, "Second literal rule", "publish-later")
			if _, err := peer.BindRuntimeLegacyRule(ctx, key, legacySyncOwner, storage.RuleBinding{
				Project: key.Project, Slug: prior.Slug, RequestID: "follow-latest",
			}); err != nil {
				t.Fatal(err)
			}
		})
		if original.Version != 1 || original.Body != in.Body || original.Created.IsZero() {
			t.Fatalf("lost publication did not return the original revision: %+v", original)
		}
		refs, err := peer.ReadRuntimeRuleReferences(ctx, key, legacySyncOwner)
		if err != nil || len(refs) != 1 || refs[0] != (storage.RuleVersionReference{Slug: in.Slug, Version: 2}) {
			t.Fatalf("follow binding did not retain the newer revision: %+v, %v", refs, err)
		}
		in.Body = "Different first rule"
		_, err = peer.PublishRuntimeLegacyRule(ctx, key.Tenant, legacySyncOwner, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
	})
	t.Run("legacy pinned binding preserves later follow mode", func(t *testing.T) {
		key := postgresLegacySyncProject(t, writer, "legacy-bind")
		first := postgresPublishLegacyRule(t, writer, "bound-rule", "Fixed literal rule", "bind-version-first")
		latest := postgresPublishLegacyRule(t, writer, first.Slug, "Latest literal rule", "bind-version-later")
		input := storage.RuleBinding{Project: key.Project, Slug: first.Slug, Version: &first.Version, Priority: 4, RequestID: "pin-first"}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var unlockProject func()
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuleBinding, error) {
			return s.bindRuntimeLegacyRuleOn(ctx, pool, key, legacySyncOwner, input)
		}, func(prior storage.RuleBinding) {
			later := storage.RuleBinding{Project: prior.Project, Slug: prior.Slug, Priority: 7, RequestID: "follow-later"}
			if _, err := peer.BindRuntimeLegacyRule(ctx, key, legacySyncOwner, later); err != nil {
				t.Fatal(err)
			}
			unlockProject = holdProjectDuringLeaseReadback(t, peer, key)
		})
		replay, err := peer.BindRuntimeLegacyRule(ctx, key, legacySyncOwner, input)
		if err != nil || replay.Version == nil || *replay.Version != first.Version || replay.Priority != input.Priority {
			t.Fatalf("the explicit replay could not recover the pinned binding while the project was locked: %v", err)
		}
		if original.Version == nil || *original.Version != first.Version || original.Priority != input.Priority {
			t.Fatalf("lost binding did not return the original fixed selection: %+v", original)
		}
		refs, err := peer.ReadRuntimeRuleReferences(ctx, key, legacySyncOwner)
		if err != nil || len(refs) != 1 || refs[0] != (storage.RuleVersionReference{Slug: first.Slug, Version: latest.Version}) {
			t.Fatalf("recovery did not preserve the later follow mode: %+v, %v", refs, err)
		}
		input.Priority++
		_, err = peer.BindRuntimeLegacyRule(ctx, key, legacySyncOwner, input)
		assertPostgresReviewFault(t, err, "CONFLICT")
		unlockProject()
	})
	t.Run("workspace sync preserves the later digest and revision", func(t *testing.T) {
		ctx := t.Context()
		key := postgresLegacySyncProject(t, writer, "workspace-sync")
		agent := postgresLegacySyncAgent(t, writer, key)
		initial := postgresPublishLegacyRule(t, writer, "workspace-rule", "First workspace policy", "workspace-publish")
		if _, err := writer.BindRuntimeLegacyRule(ctx, key, legacySyncOwner, storage.RuleBinding{
			Project: key.Project, Slug: initial.Slug, RequestID: "workspace-follow",
		}); err != nil {
			t.Fatal(err)
		}
		input := postgresLegacySyncReport(t, writer, key, agent)
		var later storage.RuleSyncReceipt
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuleSyncReceipt, error) {
			return s.writeRuntimeRuleSyncOn(ctx, pool, key, agent, input, postgresLegacySyncManifest)
		}, func(prior storage.RuleSyncReceipt) {
			postgresPublishLegacyRule(t, peer, initial.Slug, "New workspace policy", "workspace-publish-later")
			status, err := peer.ReadRuntimeRuleSync(ctx, key, agent, input.RuleSyncScope, postgresLegacySyncManifest)
			if err != nil || status.State != "out_of_date" || status.CurrentDigest == prior.ManifestDigest {
				t.Fatalf("new rule did not invalidate the original sync: %+v, %v", status, err)
			}
			next := input
			next.ExpectedRevision, next.RequestID, next.ManifestDigest = &prior.Revision, "sync-later", status.CurrentDigest
			later, err = peer.WriteRuntimeRuleSync(ctx, key, agent, next, postgresLegacySyncManifest)
			if err != nil {
				t.Fatal(err)
			}
		})
		status, err := peer.ReadRuntimeRuleSync(ctx, key, agent, input.RuleSyncScope, postgresLegacySyncManifest)
		if err != nil || status.State != "current" || status.Receipt == nil || *status.Receipt != later ||
			later.Revision != 2 || original.Revision != 1 || original.ManifestDigest != input.ManifestDigest {
			t.Fatalf("readback changed the original or latest sync: %+v, %+v, %v", original, status, err)
		}
		input.ManifestDigest = later.ManifestDigest
		_, err = peer.WriteRuntimeRuleSync(ctx, key, agent, input, postgresLegacySyncManifest)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "rule.synced", 2)
	})
	t.Run("sync readback rejects the replaced credential", func(t *testing.T) {
		ctx := t.Context()
		key := postgresLegacySyncProject(t, writer, "workspace-rotated")
		agent := postgresLegacySyncAgent(t, writer, key)
		input := postgresLegacySyncReport(t, writer, key, agent)
		const replacement = "postgres-fixture-workspace-replacement"
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			if _, err := peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{
				Tenant: key.Tenant, Project: key.Project, AgentID: key.Project, OwnerCredential: legacySyncOwner,
				NewCredential: replacement, Lifetime: time.Hour, RequestID: "rotate-after-sync",
			}); err != nil {
				t.Fatal(err)
			}
		}}
		out, err := writer.writeRuntimeRuleSyncOn(ctx, lost, key, agent, input, postgresLegacySyncManifest)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		if out.Revision != 0 || out.ManifestDigest != "" {
			t.Fatal("readback disclosed the workspace receipt to a replaced credential")
		}
		status, err := peer.ReadRuntimeRuleSync(ctx, key, replacement, input.RuleSyncScope, postgresLegacySyncManifest)
		if err != nil || status.Receipt == nil || status.Receipt.Revision != 1 {
			t.Fatalf("replacement credential could not read the committed sync: %+v, %v", status, err)
		}
		replayed, err := peer.WriteRuntimeRuleSync(ctx, key, replacement, input, postgresLegacySyncManifest)
		if err != nil || replayed != *status.Receipt {
			t.Fatalf("active credential for the same identity did not recover the original response: %+v, %v", replayed, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "rule.synced", 1)
	})
	t.Run("uncommitted sync waits for explicit retry", func(t *testing.T) {
		ctx := t.Context()
		key := postgresLegacySyncProject(t, writer, "workspace-abort")
		agent := postgresLegacySyncAgent(t, writer, key)
		input := postgresLegacySyncReport(t, writer, key, agent)
		lost := runnerCommitLoss{transactionStarter: writer.pool}
		out, err := writer.writeRuntimeRuleSyncOn(ctx, lost, key, agent, input, postgresLegacySyncManifest)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.Revision != 0 {
			t.Fatal("readback acknowledged a sync without a committed receipt")
		}
		status, err := peer.ReadRuntimeRuleSync(ctx, key, agent, input.RuleSyncScope, postgresLegacySyncManifest)
		if err != nil || status.State != "unreported" || status.Receipt != nil {
			t.Fatalf("uncommitted sync changed the workspace: %+v, %v", status, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "rule.synced", 0)
		out, err = peer.WriteRuntimeRuleSync(ctx, key, agent, input, postgresLegacySyncManifest)
		if err != nil || out.Revision != 1 || out.ManifestDigest != input.ManifestDigest {
			t.Fatalf("explicit retry did not record the first revision: %+v, %v", out, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "rule.synced", 1)
	})
}

func postgresLegacySyncProject(t *testing.T, writer *Schema, project string) storage.ProjectKey {
	t.Helper()
	key := storage.ProjectKey{Tenant: legacySyncTenant, Project: project}
	if _, err := writer.CreateRuntimeProject(t.Context(), key, legacySyncOwner, "done"); err != nil {
		t.Fatal(err)
	}
	return key
}

func postgresPublishLegacyRule(t *testing.T, writer *Schema, slug, body, request string) storage.Rule {
	t.Helper()
	out, err := writer.PublishRuntimeLegacyRule(t.Context(), legacySyncTenant, legacySyncOwner,
		storage.RuleInput{Slug: slug, Body: body, RequestID: request})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func postgresLegacySyncAgent(t *testing.T, writer *Schema, key storage.ProjectKey) string {
	t.Helper()
	token := "postgres-fixture-rule-sync-" + key.Project
	if _, _, err := writer.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: key,
		ID: key.Project, Name: "Workspace agent", Scope: "write", OwnerCredential: legacySyncOwner, Credential: token}); err != nil {
		t.Fatal(err)
	}
	return token
}

func postgresLegacySyncManifest(_ context.Context, _ storage.RuleSyncScope, rules storage.RuntimeRuleRendering) (string, error) {
	body, err := json.Marshal(rules.LegacyRules)
	return credentialDigest(string(body)), err
}

func postgresLegacySyncReport(t *testing.T, writer *Schema, key storage.ProjectKey, agent string) storage.RuleSyncReport {
	t.Helper()
	scope := storage.RuleSyncScope{Project: key.Project, Target: "codex", Machine: "workspace-machine", WorkspaceID: credentialDigest(key.Project)}
	status, err := writer.ReadRuntimeRuleSync(t.Context(), key, agent, scope, postgresLegacySyncManifest)
	if err != nil || status.Receipt != nil {
		t.Fatalf("fixture workspace is not new: %+v, %v", status, err)
	}
	zero := int64(0)
	return storage.RuleSyncReport{RuleSyncScope: scope, ManifestDigest: status.CurrentDigest, RequestID: "sync-first", ExpectedRevision: &zero}
}
