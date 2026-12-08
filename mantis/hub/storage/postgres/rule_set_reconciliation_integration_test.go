// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const ruleSetFixtureTenant = "rule-set-readback"
const ruleSetFixtureOwner = "postgres-test-rule-set-readback-owner"

func verifyPostgresRuleSetReadback(t *testing.T, writer, peer *Schema) {
	t.Helper()
	if err := writer.BootstrapRuntimeOwner(t.Context(), ruleSetFixtureTenant, ruleSetFixtureOwner); err != nil {
		t.Fatal(err)
	}
	t.Run("creation", func(t *testing.T) {
		ctx := t.Context()
		in := storage.RuleSetInput{Slug: "creation", Name: "Original set", RequestID: "create-first"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuleSet, error) {
			return s.createRuntimeRuleSetOn(ctx, pool, ruleSetFixtureTenant, ruleSetFixtureOwner, in, "{}")
		}, func(storage.RuleSet) {})
		if original.Slug != in.Slug || original.Name != in.Name || original.CreatedAt.IsZero() {
			t.Fatalf("unexpected creation result: %+v", original)
		}
		in.Name = "Different set"
		_, err := peer.CreateRuntimeRuleSet(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, in, "{}")
		assertPostgresReviewFault(t, err, "CONFLICT")
	})
	t.Run("draft preserves later versions", func(t *testing.T) {
		ctx := t.Context()
		in := postgresRuleSetDraft(t, writer, "draft")
		in.RequestID = "draft-first"
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuleFileVersion, error) {
			return s.writeRuntimeRuleFileOn(ctx, pool, ruleSetFixtureTenant, ruleSetFixtureOwner, in, "[]", false)
		}, func(prior storage.RuleFileVersion) {
			next := in
			next.ExpectedVersion, next.RequestID, next.Body = &prior.Version, "draft-next", "Second draft"
			if _, err := peer.WriteRuntimeRuleFile(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, next, "[]", false); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeRuleSet(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, storage.RuleSetQuery{RuleSet: in.RuleSet, Draft: true})
		if err != nil || len(current.Files) != 1 || current.Files[0].Version != 2 || current.Files[0].Body != "Second draft" || original.Version != 1 {
			t.Fatalf("draft recovery did not preserve the original and later versions: %+v, %v", current.Files, err)
		}
		in.Body = "Different draft"
		_, err = peer.WriteRuntimeRuleFile(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, in, "[]", false)
		assertPostgresReviewFault(t, err, "CONFLICT")
	})
	t.Run("release preserves the frozen draft and later release", func(t *testing.T) {
		ctx := t.Context()
		draft := postgresRuleSetDraft(t, writer, "release")
		key := storage.ProjectKey{Tenant: ruleSetFixtureTenant, Project: "release"}
		if _, err := writer.CreateRuntimeProject(ctx, key, ruleSetFixtureOwner, "done"); err != nil {
			t.Fatal(err)
		}
		file, err := writer.WriteRuntimeRuleFile(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, draft, "[]", false)
		if err != nil {
			t.Fatal(err)
		}
		zero := 0
		in := storage.RuleSetReleaseInput{RuleSet: draft.RuleSet, ExpectedRelease: &zero, RequestID: "release-first", Notes: "Original release"}
		fingerprint := credentialDigest("0\x00" + in.Notes)
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuleSetRelease, error) {
			return s.releaseRuntimeRuleSetOn(ctx, pool, ruleSetFixtureTenant, ruleSetFixtureOwner, in, "{}", fingerprint)
		}, func(prior storage.RuleSetRelease) {
			draft.ExpectedVersion, draft.Body = &file.Version, "Later draft"
			if _, err := peer.WriteRuntimeRuleFile(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, draft, "[]", false); err != nil {
				t.Fatal(err)
			}
			next := in
			next.ExpectedRelease, next.RequestID, next.Notes = &prior.Release, "release-next", "Later release"
			if _, err := peer.ReleaseRuntimeRuleSet(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, next, "{}", credentialDigest("1\x00"+next.Notes)); err != nil {
				t.Fatal(err)
			}
		})
		assertPostgresRuleReleaseFile(t, peer, in.RuleSet, 1, "First draft")
		assertPostgresRuleReleaseFile(t, peer, in.RuleSet, 2, "Later draft")
		assertPostgresReadbackEvents(t, peer, key, "rule.released", 2)
		if original.Release != 1 || original.Notes != in.Notes {
			t.Fatalf("unexpected recovered release: %+v", original)
		}
		in.Notes = "Different notes"
		_, err = peer.ReleaseRuntimeRuleSet(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, in, "{}", credentialDigest("0\x00"+in.Notes))
		assertPostgresReviewFault(t, err, "CONFLICT")
	})
	t.Run("binding keeps the later removal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		draft := postgresRuleSetDraft(t, writer, "binding")
		key := storage.ProjectKey{Tenant: ruleSetFixtureTenant, Project: "binding"}
		if _, err := writer.CreateRuntimeProject(ctx, key, ruleSetFixtureOwner, "done"); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.WriteRuntimeRuleFile(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, draft, "[]", false); err != nil {
			t.Fatal(err)
		}
		zero, pin := 0, 1
		release := storage.RuleSetReleaseInput{RuleSet: draft.RuleSet, ExpectedRelease: &zero, RequestID: "seed-release"}
		if _, err := writer.ReleaseRuntimeRuleSet(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, release, "{}", credentialDigest("0\x00")); err != nil {
			t.Fatal(err)
		}
		in := storage.RuleSetBinding{Project: key.Project, RuleSet: draft.RuleSet, PinnedRelease: &pin, Priority: 5, RequestID: "bind-first"}
		remove := in
		remove.RequestID = "bind-remove"
		var held pgx.Tx
		var removed storage.RuleSetBinding
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuleSetBinding, error) {
			return s.setRuntimeRuleBindingOn(ctx, pool, ruleSetFixtureTenant, ruleSetFixtureOwner, in, false)
		}, func(storage.RuleSetBinding) {
			var err error
			removed, err = peer.SetRuntimeRuleBinding(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, remove, true)
			if err != nil {
				t.Fatal(err)
			}
			held, err = peer.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = held.Rollback(context.Background()) })
			if err := requireRuntimeRuleSet(ctx, held, key.Tenant, in.RuleSet, true); err != nil {
				t.Fatal(err)
			}
			if _, _, err := lockTaskProject(ctx, held, key); err != nil {
				t.Fatal(err)
			}
		})
		replayedRemoval, err := peer.SetRuntimeRuleBinding(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, remove, true)
		if err != nil || replayedRemoval.Project != removed.Project || replayedRemoval.RuleSet != removed.RuleSet ||
			replayedRemoval.PinnedRelease == nil || *replayedRemoval.PinnedRelease != pin {
			t.Fatalf("the committed removal could not be replayed while the rule set and project were locked: %v", err)
		}
		_, err = peer.SetRuntimeRuleBinding(ctx, ruleSetFixtureTenant, ruleSetFixtureOwner, in, true)
		assertPostgresReviewFault(t, err, "CONFLICT")
		if err := held.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		current, err := peer.ReadRuntimeRuleManagement(ctx, key, ruleSetFixtureOwner, "")
		if err != nil || len(current.Bindings) != 0 || original.Priority != in.Priority || original.PinnedRelease == nil || *original.PinnedRelease != pin {
			t.Fatalf("binding recovery altered the later removal: %+v, %+v, %v", original, current.Bindings, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "project.rules_changed", 2)
	})
	t.Run("revoked editor cannot recover a draft receipt", func(t *testing.T) {
		ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
		draft := postgresRuleSetDraft(t, writer, "revoked-editor")
		draft.RequestID = "delegated-draft"
		key := storage.ProjectKey{Tenant: ruleSetFixtureTenant, Project: "revoked-editor"}
		if _, err := writer.CreateRuntimeProject(ctx, key, ruleSetFixtureOwner, "done"); err != nil {
			t.Fatal(err)
		}
		const editor = "postgres-rule-fixture-editor"
		if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, ID: "editor",
			Name: "Editor", Scope: "write", OwnerCredential: ruleSetFixtureOwner, Credential: editor}); err != nil {
			t.Fatal(err)
		}
		enabled, expected := true, int64(0)
		grant := storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{Project: key.Project, AgentID: "editor"},
			Resource: storage.RuleSetResource, ResourceID: draft.RuleSet, Action: storage.EditRuleDraft,
			Channel: storage.CredentialChannelMCP, Enabled: &enabled, ExpectedVersion: &expected}
		if _, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, ruleSetFixtureOwner, grant); err != nil {
			t.Fatal(err)
		}
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			enabled, expected = false, 1
			if _, err := peer.WriteRuntimeRuleGrant(ctx, key.Tenant, ruleSetFixtureOwner, grant); err != nil {
				t.Fatal(err)
			}
		}}
		result, err := writer.writeRuntimeRuleFileOn(ctx, lost, key.Tenant, editor, draft, "[]", false)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		if result.Version != 0 || result.Body != "" {
			t.Fatal("readback disclosed the delegated draft after revocation")
		}
		current, err := peer.ReadRuntimeRuleSet(ctx, key.Tenant, ruleSetFixtureOwner, storage.RuleSetQuery{RuleSet: draft.RuleSet, Draft: true})
		if err != nil || len(current.Files) != 1 || current.Files[0].Version != 1 || current.Files[0].Author != "editor" {
			t.Fatalf("revocation changed the committed draft: %+v, %v", current.Files, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "rule.draft_changed", 1)
	})
	t.Run("uncommitted release waits for explicit retry", func(t *testing.T) {
		ctx := t.Context()
		draft := postgresRuleSetDraft(t, writer, "rollback-release")
		key := storage.ProjectKey{Tenant: ruleSetFixtureTenant, Project: "rollback-release"}
		if _, err := writer.CreateRuntimeProject(ctx, key, ruleSetFixtureOwner, "done"); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.WriteRuntimeRuleFile(ctx, key.Tenant, ruleSetFixtureOwner, draft, "[]", false); err != nil {
			t.Fatal(err)
		}
		zero := 0
		in := storage.RuleSetReleaseInput{RuleSet: draft.RuleSet, ExpectedRelease: &zero, RequestID: "retry-release"}
		fingerprint := credentialDigest("0\x00")
		result, err := writer.releaseRuntimeRuleSetOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, key.Tenant, ruleSetFixtureOwner, in, "{}", fingerprint)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if result.Release != 0 {
			t.Fatal("readback acknowledged an uncommitted release")
		}
		_, err = peer.ReadRuntimeRuleSet(ctx, key.Tenant, ruleSetFixtureOwner, storage.RuleSetQuery{RuleSet: in.RuleSet})
		assertPostgresReviewFault(t, err, "NOT_FOUND")
		assertPostgresReadbackEvents(t, peer, key, "rule.released", 0)
		result, err = peer.ReleaseRuntimeRuleSet(ctx, key.Tenant, ruleSetFixtureOwner, in, "{}", fingerprint)
		if err != nil || result.Release != 1 {
			t.Fatalf("explicit retry did not create the first release: %+v, %v", result, err)
		}
		assertPostgresRuleReleaseFile(t, peer, in.RuleSet, 1, "First draft")
		assertPostgresReadbackEvents(t, peer, key, "rule.released", 1)
	})
}

func postgresRuleSetDraft(t *testing.T, writer *Schema, slug string) storage.RuleFileInput {
	t.Helper()
	_, err := writer.CreateRuntimeRuleSet(t.Context(), ruleSetFixtureTenant, ruleSetFixtureOwner,
		storage.RuleSetInput{Slug: slug, Name: slug, Global: true}, "{}")
	if err != nil {
		t.Fatal(err)
	}
	zero := 0
	return storage.RuleFileInput{RuleSet: slug, LogicalPath: "policy.md", Target: "all", Body: "First draft", ExpectedVersion: &zero}
}

func assertPostgresRuleReleaseFile(t *testing.T, s *Schema, slug string, release int, body string) {
	t.Helper()
	found, err := s.ReadRuntimeRuleSet(t.Context(), ruleSetFixtureTenant, ruleSetFixtureOwner, storage.RuleSetQuery{RuleSet: slug, Release: release})
	if err != nil || found.Release != release || len(found.Files) != 1 || found.Files[0].Body != body {
		t.Fatalf("release %d did not retain its frozen draft: %+v, %v", release, found, err)
	}
}
