// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"context"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

func verifyMongoRuleCatalogReadback(t *testing.T, writer, peer *Store) {
	t.Run("committed rule catalog and grant receipts do not wait for the tenant writer", func(t *testing.T) {
		verifyMongoRuleReceiptsUnderTenantWriteLock(t, writer, peer)
	})
	t.Run("publication receipt preserves the newer release under write locks", func(t *testing.T) {
		verifyMongoLockedRuleReleaseReceipt(t, writer, peer)
	})
	t.Run("creation restores the original rule set", func(t *testing.T) {
		ctx := t.Context()
		const tenant = "reconciliation"
		in := storage.RuleSetInput{Slug: "receipt-created", Name: "Original rules", RequestID: "create-first"}
		original := recoverMongoWorkerResult(t, writer, peer, "rule set creation", func(s *Store) (storage.RuleSet, error) {
			return s.CreateRuntimeRuleSet(ctx, tenant, reconciliationOwner, in, "{}")
		}, func(_ storage.RuleSet) {
			mongoRuleSetForRecovery(t, peer, "receipt-created-by-peer")
		})
		if original.Slug != in.Slug || original.Name != in.Name || original.CreatedAt.IsZero() {
			t.Fatal("creation did not restore the original rule set")
		}
	})
	t.Run("delegated draft returns its historic version after a newer edit", func(t *testing.T) {
		ctx := t.Context()
		key, _, worker := mongoWorkerWriteFixture(t, writer, "rule-draft")
		slug := mongoRuleSetForRecovery(t, writer, "receipt-draft")
		mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
		mongoDraftDelegate(t, writer, key, "worker-rule-draft", slug)
		before := mongoPlanControlCursor(t, peer, key)
		in := mongoRuleDraftForRecovery(slug)
		got := recoverMongoWorkerResult(t, writer, peer, "delegated draft", func(s *Store) (storage.RuleFileVersion, error) {
			return s.WriteRuntimeRuleFile(mcp, key.Tenant, worker, in, "[]", false)
		}, func(prior storage.RuleFileVersion) {
			next := in
			next.ExpectedVersion, next.RequestID, next.Body = &prior.Version, "draft-next", "Run contract checks."
			if _, err := peer.WriteRuntimeRuleFile(ctx, key.Tenant, reconciliationOwner, next, "[]", false); err != nil {
				t.Fatal(err)
			}
		})
		draft := mongoReadDraftForRecovery(t, peer, key.Tenant, slug)
		if got.Version != 1 || got.Author != "worker-rule-draft" || len(draft.Files) != 1 ||
			draft.Files[0].Version != 2 || draft.Files[0].Body != "Run contract checks." {
			t.Fatal("receipt recovery changed the current draft")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
	})
	t.Run("delegated draft recovery denies an Agent after revocation", func(t *testing.T) {
		ctx := t.Context()
		key, _, worker := mongoWorkerWriteFixture(t, writer, "rule-denied")
		slug := mongoRuleSetForRecovery(t, writer, "receipt-draft-revoked")
		mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
		grant := mongoDraftDelegate(t, writer, key, "worker-rule-denied", slug)
		before := mongoPlanControlCursor(t, peer, key)
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			grant.RequestID, grant.ExpectedVersion, grant.Enabled = "revoke-draft", new(int64(1)), new(false)
			if _, err := peer.WriteRuntimeRuleGrant(ctx, key.Tenant, reconciliationOwner, grant); err != nil {
				t.Fatal(err)
			}
		})
		defer stop()
		got, err := monitored.WriteRuntimeRuleFile(mcp, key.Tenant, worker, mongoRuleDraftForRecovery(slug), "[]", false)
		assertClaimFault(t, err, "FORBIDDEN")
		draft := mongoReadDraftForRecovery(t, peer, key.Tenant, slug)
		if got.Version != 0 || len(draft.Files) != 1 || draft.Files[0].Version != 1 {
			t.Fatal("revocation did not withhold the original draft reply")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("release restores the original frozen version", func(t *testing.T) {
		ctx := t.Context()
		const tenant = "reconciliation"
		slug := mongoRuleSetForRecovery(t, writer, "receipt-release")
		draft := mongoRuleDraftForRecovery(slug)
		if _, err := writer.WriteRuntimeRuleFile(ctx, tenant, reconciliationOwner, draft, "[]", false); err != nil {
			t.Fatal(err)
		}
		current := mongoReadDraftForRecovery(t, writer, tenant, slug)
		in := storage.RuleSetReleaseInput{RuleSet: slug, RequestID: "release-first", ExpectedRelease: new(0), ExpectedDraft: current.DraftDigest}
		got := recoverMongoWorkerResult(t, writer, peer, "rule release", func(s *Store) (storage.RuleSetRelease, error) {
			return s.ReleaseRuntimeRuleSet(ctx, tenant, reconciliationOwner, in, "{}", digestCredential(in.RequestID))
		}, func(prior storage.RuleSetRelease) {
			next := in
			next.ExpectedRelease, next.RequestID = &prior.Release, "release-next"
			if _, err := peer.ReleaseRuntimeRuleSet(ctx, tenant, reconciliationOwner, next, "{}", digestCredential(next.RequestID)); err != nil {
				t.Fatal(err)
			}
		})
		latest, err := peer.ReadRuntimeRuleRelease(ctx, tenant, reconciliationOwner, slug, 0)
		if err != nil || got.Release != 1 || latest.Release != 2 || len(latest.Files) != 1 {
			t.Fatalf("recovery changed the current release: %v", err)
		}
	})
	t.Run("binding recovery preserves a subsequent unbind", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "rule-bind-recovery")
		slug := mongoRuleSetForRecovery(t, writer, "receipt-binding")
		if _, err := writer.WriteRuntimeRuleFile(ctx, key.Tenant, reconciliationOwner, mongoRuleDraftForRecovery(slug), "[]", false); err != nil {
			t.Fatal(err)
		}
		release := storage.RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: new(0), RequestID: "publish-binding"}
		if _, err := writer.ReleaseRuntimeRuleSet(ctx, key.Tenant, reconciliationOwner, release, "{}", digestCredential(release.RequestID)); err != nil {
			t.Fatal(err)
		}
		before := mongoPlanControlCursor(t, peer, key)
		in := storage.RuleSetBinding{Project: key.Project, RuleSet: slug, PinnedRelease: new(1), RequestID: "bind-first"}
		got := recoverMongoWorkerResult(t, writer, peer, "rule binding", func(s *Store) (storage.RuleSetBinding, error) {
			return s.SetRuntimeRuleBinding(ctx, key.Tenant, reconciliationOwner, in, false)
		}, func(_ storage.RuleSetBinding) {
			next := in
			next.RequestID = "unbind-later"
			if _, err := peer.SetRuntimeRuleBinding(ctx, key.Tenant, reconciliationOwner, next, true); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeRuleReferences(ctx, key, reconciliationOwner)
		if err != nil || got.PinnedRelease == nil || *got.PinnedRelease != 1 || len(current) != 0 {
			t.Fatalf("binding recovery changed a subsequent unbind: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("repository binding and unbind replay preserve a newer binding under write locks", func(t *testing.T) {
		verifyMongoLockedRuleSetBindingReceipts(t, writer, peer)
	})
	t.Run("legacy binding receipt preserves a newer rule selection under a write lock", func(t *testing.T) {
		verifyMongoLockedLegacyBindingReceipt(t, writer, peer)
	})
	t.Run("grant recovery preserves a subsequent revocation", func(t *testing.T) {
		ctx := t.Context()
		key, _, _ := mongoWorkerWriteFixture(t, writer, "rule-grant")
		slug := mongoRuleSetForRecovery(t, writer, "receipt-grant")
		in := mongoDraftGrantForRecovery(key, "worker-rule-grant", slug)
		before := mongoPlanControlCursor(t, peer, key)
		got := recoverMongoWorkerResult(t, writer, peer, "rule grant", func(s *Store) (storage.RuleGrant, error) {
			return s.WriteRuntimeRuleGrant(ctx, key.Tenant, reconciliationOwner, in)
		}, func(prior storage.RuleGrant) {
			next := in
			next.RequestID, next.ExpectedVersion, next.Enabled = "revoke-later", &prior.Version, new(false)
			if _, err := peer.WriteRuntimeRuleGrant(ctx, key.Tenant, reconciliationOwner, next); err != nil {
				t.Fatal(err)
			}
		})
		list, err := peer.ListRuntimeRuleGrants(ctx, key.Tenant, reconciliationOwner, in.RuleGrantActor)
		if err != nil || got.Version != 1 || !got.Enabled || len(list) != 1 || list[0].Version != 2 || list[0].Enabled {
			t.Fatalf("grant recovery changed the newer grant: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
}

func verifyMongoRuleReceiptsUnderTenantWriteLock(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key := reconciliationProject(t, writer, "rule-catalog-locked-replay")
	const agent = "rule-catalog-locked-agent"
	worker := createReconciliationAgent(t, writer, key, agent)
	creation := storage.RuleSetInput{Slug: "locked-rule-catalog", Name: "Rules before edits", RequestID: "locked-catalog-create"}
	created, err := writer.CreateRuntimeRuleSet(ctx, key.Tenant, reconciliationOwner, creation, "{}")
	if err != nil {
		t.Fatal(err)
	}
	draftGrant := mongoDraftDelegate(t, writer, key, agent, creation.Slug)
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	draft := mongoRuleDraftForRecovery(creation.Slug)
	firstDraft, err := writer.WriteRuntimeRuleFile(mcp, key.Tenant, worker, draft, "[]", false)
	if err != nil || firstDraft.Version != 1 {
		t.Fatalf("seed delegated draft: %+v (%v)", firstDraft, err)
	}
	newer := draft
	newer.Body, newer.ExpectedVersion, newer.RequestID = "Current Owner draft.", &firstDraft.Version, "locked-draft-newer"
	if _, err := peer.WriteRuntimeRuleFile(ctx, key.Tenant, reconciliationOwner, newer, "[]", false); err != nil {
		t.Fatal(err)
	}
	grant := storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{Project: key.Project, AgentID: agent},
		Resource: storage.ProjectRuleResource, ResourceID: key.Project, Action: storage.EditRuleOverride,
		Channel: storage.CredentialChannelMCP, ExpectedVersion: new(int64(0)), Enabled: new(true), RequestID: "locked-grant"}
	granted, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, reconciliationOwner, grant)
	if err != nil || granted.Version != 1 {
		t.Fatalf("seed rule grant: %+v (%v)", granted, err)
	}
	revoke := grant
	revoke.ExpectedVersion, revoke.Enabled, revoke.RequestID = &granted.Version, new(false), "locked-revoke"
	if _, err := peer.WriteRuntimeRuleGrant(ctx, key.Tenant, reconciliationOwner, revoke); err != nil {
		t.Fatal(err)
	}
	legacy := storage.RuleInput{Slug: "locked-legacy-receipt", Body: "Original legacy rule.", RequestID: "locked-legacy-first"}
	if _, err := writer.PublishRuntimeLegacyRule(ctx, key.Tenant, reconciliationOwner, legacy); err != nil {
		t.Fatal(err)
	}
	latestLegacy := legacy
	latestLegacy.Body, latestLegacy.RequestID = "Current legacy rule.", "locked-legacy-newer"
	if _, err := peer.PublishRuntimeLegacyRule(ctx, key.Tenant, reconciliationOwner, latestLegacy); err != nil {
		t.Fatal(err)
	}
	before := mongoPlanControlCursor(t, peer, key)
	unlock := lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
		return writer.admitTenantWrite(tx, tenantWriteLane(tenantWriteScope(key.Tenant)))
	})
	t.Run("rule set creation", func(t *testing.T) {
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		out, err := peer.CreateRuntimeRuleSet(limited, key.Tenant, reconciliationOwner, creation, "{}")
		if err != nil || out.Name != created.Name || !out.CreatedAt.Equal(created.CreatedAt) {
			t.Fatalf("creation replay under tenant write lock: %+v (%v)", out, err)
		}
		_, err = peer.CreateRuntimeRuleSet(limited, key.Tenant, reconciliationOwner, creation, `{"different":true}`)
		assertClaimFault(t, err, "CONFLICT")
	})
	t.Run("delegated draft edit", func(t *testing.T) {
		limited, cancel := context.WithTimeout(mcp, time.Second)
		defer cancel()
		out, err := peer.WriteRuntimeRuleFile(limited, key.Tenant, worker, draft, "[]", false)
		if err != nil || out.Version != 1 || out.Body != firstDraft.Body || out.Author != agent {
			t.Fatalf("draft replay under tenant write lock: %+v (%v)", out, err)
		}
		_, err = peer.WriteRuntimeRuleFile(storage.WithCredentialRequestChannel(limited, storage.CredentialChannelREST), key.Tenant, worker, draft, "[]", false)
		assertClaimFault(t, err, "FORBIDDEN")
	})
	t.Run("grant and revocation", func(t *testing.T) {
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		out, err := peer.WriteRuntimeRuleGrant(limited, key.Tenant, reconciliationOwner, grant)
		if err != nil || out.Version != 1 || !out.Enabled {
			t.Fatalf("grant replay under tenant write lock: %+v (%v)", out, err)
		}
		out, err = peer.WriteRuntimeRuleGrant(limited, key.Tenant, reconciliationOwner, revoke)
		if err != nil || out.Version != 2 || out.Enabled {
			t.Fatalf("revocation replay under tenant write lock: %+v (%v)", out, err)
		}
		changed := grant
		changed.Enabled = new(false)
		_, err = peer.WriteRuntimeRuleGrant(limited, key.Tenant, reconciliationOwner, changed)
		assertClaimFault(t, err, "CONFLICT")
	})
	t.Run("legacy publication", func(t *testing.T) {
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		out, err := peer.PublishRuntimeLegacyRule(limited, key.Tenant, reconciliationOwner, legacy)
		if err != nil || out.Version != 1 || out.Body != legacy.Body {
			t.Fatalf("legacy publication replay under tenant write lock: %+v (%v)", out, err)
		}
		latestLegacy.RequestID = legacy.RequestID
		_, err = peer.PublishRuntimeLegacyRule(limited, key.Tenant, reconciliationOwner, latestLegacy)
		assertClaimFault(t, err, "CONFLICT")
	})
	unlock()
	current := mongoReadDraftForRecovery(t, peer, key.Tenant, creation.Slug)
	if len(current.Files) != 1 || current.Files[0].Version != 2 || current.Files[0].Body != newer.Body {
		t.Fatalf("receipt replay changed the newer draft: %+v", current.Files)
	}
	grants, err := peer.ListRuntimeRuleGrants(ctx, key.Tenant, reconciliationOwner, grant.RuleGrantActor)
	if err != nil || len(grants) != 2 {
		t.Fatalf("unexpected current rule grants: %+v (%v)", grants, err)
	}
	for _, row := range grants {
		if row.Action == grant.Action && (row.Enabled || row.Version != 2) {
			t.Fatalf("grant replay changed the later revocation: %+v", row)
		}
	}
	legacyHead, err := peer.readLegacyRuleVersion(ctx, legacyRuleID{Tenant: key.Tenant, Slug: legacy.Slug}, nil, true)
	if err != nil || legacyHead.ID.Version != 2 || legacyHead.Body != latestLegacy.Body {
		t.Fatalf("legacy replay changed the later publication: %+v (%v)", legacyHead, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
	draftGrant.ExpectedVersion, draftGrant.Enabled, draftGrant.RequestID = new(int64(1)), new(false), "locked-draft-revoke"
	if _, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, reconciliationOwner, draftGrant); err != nil {
		t.Fatal(err)
	}
	denied, err := peer.WriteRuntimeRuleFile(mcp, key.Tenant, worker, draft, "[]", false)
	assertClaimFault(t, err, "FORBIDDEN")
	if denied.Version != 0 || denied.Body != "" {
		t.Fatal("revoked draft editor received the original response")
	}
}

func verifyMongoRuleWorkspaceReadback(t *testing.T, writer, peer *Store) {
	t.Run("workspace confirmation receipt replays under write locks without rendering", func(t *testing.T) {
		verifyMongoLockedRuleSyncReceipt(t, writer, peer)
	})
	t.Run("committed project variables replay while a peer holds the write lock", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "rule-vars-locked-replay")
		original := storage.ProjectRuleVariablesInput{Project: key.Project, ExpectedRevision: new(0), RequestID: "locked-vars-original"}
		first, err := writer.WriteRuntimeRuleVariables(ctx, key, reconciliationOwner, original, `{"mode":"original"}`)
		if err != nil || first.Revision != 1 {
			t.Fatalf("seed original variables: %+v (%v)", first, err)
		}
		next := original
		next.ExpectedRevision, next.RequestID = &first.Revision, "locked-vars-newer"
		second, err := peer.WriteRuntimeRuleVariables(ctx, key, reconciliationOwner, next, `{"mode":"current"}`)
		if err != nil || second.Revision != 2 {
			t.Fatalf("seed the newer variables: %+v (%v)", second, err)
		}
		before := mongoPlanControlCursor(t, writer, key)
		session, err := writer.db.Client().StartSession()
		if err != nil {
			t.Fatal(err)
		}
		defer session.EndSession(ctx)
		if err := session.StartTransaction(snapshotTransaction()); err != nil {
			t.Fatal(err)
		}
		tx := mongo.NewSessionContext(ctx, session)
		if _, err := writer.loadLeaseProject(tx, key, false); err != nil {
			t.Fatal(err)
		}
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		replay, err := peer.WriteRuntimeRuleVariables(limited, key, reconciliationOwner, original, `{"mode":"original"}`)
		if err != nil || replay.Revision != first.Revision || replay.Variables["mode"] != "original" {
			t.Fatalf("replay under project write lock: %+v (%v)", replay, err)
		}
		_, err = peer.WriteRuntimeRuleVariables(limited, key, reconciliationOwner, original, `{"mode":"different"}`)
		assertClaimFault(t, err, "CONFLICT")
		pending := next
		pending.ExpectedRevision, pending.RequestID = &second.Revision, "locked-vars-pending"
		writeBudget, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		_, err = peer.WriteRuntimeRuleVariables(writeBudget, key, reconciliationOwner, pending, `{"mode":"pending"}`)
		assertClaimFault(t, err, "STORAGE_UNAVAILABLE")
		if err := session.AbortTransaction(tx); err != nil {
			t.Fatal(err)
		}
		current, err := peer.ReadRuntimeRuleVariables(ctx, key, reconciliationOwner)
		if err != nil || current.Revision != second.Revision || current.Variables["mode"] != "current" {
			t.Fatalf("replay changed the newer variables: %+v (%v)", current, err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
		committed, err := peer.WriteRuntimeRuleVariables(ctx, key, reconciliationOwner, pending, `{"mode":"pending"}`)
		if err != nil || committed.Revision != 3 || committed.Variables["mode"] != "pending" {
			t.Fatalf("retry a fresh write after the lock is released: %+v (%v)", committed, err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
	})
	t.Run("variable recovery keeps the newer project revision", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "rule-vars-recovery")
		in := storage.ProjectRuleVariablesInput{Project: key.Project, ExpectedRevision: new(0), RequestID: "vars-first"}
		before := mongoPlanControlCursor(t, peer, key)
		got := recoverMongoWorkerResult(t, writer, peer, "project variables", func(s *Store) (storage.ProjectRuleVariables, error) {
			return s.WriteRuntimeRuleVariables(ctx, key, reconciliationOwner, in, `{"mode":"old"}`)
		}, func(prior storage.ProjectRuleVariables) {
			next := in
			next.ExpectedRevision, next.RequestID = &prior.Revision, "vars-next"
			if _, err := peer.WriteRuntimeRuleVariables(ctx, key, reconciliationOwner, next, `{"mode":"new"}`); err != nil {
				t.Fatal(err)
			}
		})
		now, err := peer.ReadRuntimeRuleVariables(ctx, key, reconciliationOwner)
		if err != nil || got.Revision != 1 || got.Variables["mode"] != "old" || now.Revision != 2 || now.Variables["mode"] != "new" {
			t.Fatalf("recovery changed the later variables: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("override recovery keeps the newer body", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "rule-override-recovery")
		in := storage.RuleOverrideInput{Project: key.Project, LogicalPath: "checks.md", Target: "all", MergeMode: "append",
			Body: "First project rule.", ExpectedVersion: new(0), RequestID: "override-first"}
		before := mongoPlanControlCursor(t, peer, key)
		got := recoverMongoWorkerResult(t, writer, peer, "project override", func(s *Store) (storage.RuleOverride, error) {
			return s.WriteRuntimeRuleOverride(ctx, key, reconciliationOwner, in, false)
		}, func(prior storage.RuleOverride) {
			next := in
			next.Body, next.ExpectedVersion, next.RequestID = "New project rule.", &prior.Version, "override-next"
			if _, err := peer.WriteRuntimeRuleOverride(ctx, key, reconciliationOwner, next, false); err != nil {
				t.Fatal(err)
			}
		})
		now, err := peer.ReadRuntimeRuleOverride(ctx, key, reconciliationOwner, storage.RuleOverrideQuery{
			Project: key.Project, LogicalPath: in.LogicalPath, Target: in.Target})
		if err != nil || got.Body != in.Body || got.Version != 1 || now.Version != 2 || now.Body != "New project rule." {
			t.Fatalf("recovery changed the newer override: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("delegated repository override replays under write lock and respects revocation", func(t *testing.T) {
		verifyMongoLockedOverrideReceipt(t, writer, peer)
	})
	t.Run("workspace recovery returns the original report without rerendering", func(t *testing.T) {
		ctx := t.Context()
		key, _, worker := mongoWorkerWriteFixture(t, writer, "rule-sync")
		in := storage.RuleSyncReport{RuleSyncScope: storage.RuleSyncScope{Project: key.Project, WorkspaceID: digestCredential("rules-fixture-workspace"),
			Machine: "receipt workstation", Target: "codex"}, ExpectedRevision: new(int64(0)), RequestID: "sync-first", ManifestDigest: digestCredential("rules-fixture-manifest")}
		calls := 0
		render := func(_ context.Context, scope storage.RuleSyncScope, input storage.RuntimeRuleRendering) (string, error) {
			calls++
			if scope != in.RuleSyncScope || input.Variables.Project != key.Project {
				t.Fatal("manifest renderer received another project")
			}
			return in.ManifestDigest, nil
		}
		before := mongoPlanControlCursor(t, peer, key)
		got := recoverMongoWorkerResult(t, writer, peer, "rules sync", func(s *Store) (storage.RuleSyncReceipt, error) {
			return s.WriteRuntimeRuleSync(ctx, key, worker, in, render)
		}, func(prior storage.RuleSyncReceipt) {
			next := in
			next.ExpectedRevision, next.RequestID = &prior.Revision, "sync-next"
			if _, err := peer.WriteRuntimeRuleSync(ctx, key, worker, next, render); err != nil {
				t.Fatal(err)
			}
		})
		if calls != 2 || got.Revision != 1 {
			t.Fatal("recovery rendered another manifest or returned a different revision")
		}
		now, err := peer.ReadRuntimeRuleSync(ctx, key, worker, in.RuleSyncScope, render)
		if err != nil || now.Receipt == nil || now.Receipt.Revision != 2 || now.Receipt.RequestID != "sync-next" {
			t.Fatalf("recovery changed the current sync report: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("legacy publication restores the original immutable rule", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "legacy-publish-recovery")
		in := storage.RuleInput{Slug: "receipt-legacy", Body: "First legacy rule.", RequestID: "legacy-first"}
		got := recoverMongoWorkerResult(t, writer, peer, "legacy publication", func(s *Store) (storage.Rule, error) {
			return s.PublishRuntimeLegacyRule(ctx, key.Tenant, reconciliationOwner, in)
		}, func(_ storage.Rule) {
			next := in
			next.Body, next.RequestID = "Later legacy rule.", "legacy-next"
			if _, err := peer.PublishRuntimeLegacyRule(ctx, key.Tenant, reconciliationOwner, next); err != nil {
				t.Fatal(err)
			}
		})
		if _, err := peer.BindRuntimeLegacyRule(ctx, key, reconciliationOwner, storage.RuleBinding{Slug: in.Slug, Project: key.Project}); err != nil {
			t.Fatal(err)
		}
		refs, err := peer.ReadRuntimeLegacyRuleReferences(ctx, key, reconciliationOwner)
		if err != nil || got.Version != 1 || got.Body != in.Body || len(refs) != 1 || refs[0].Version != 2 {
			t.Fatalf("recovery changed the current legacy revision: %v", err)
		}
	})
	t.Run("legacy pin recovery keeps the later follow policy", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "legacy-bind-recovery")
		const slug = "receipt-legacy-binding"
		for _, body := range []string{"First rule.", "Second rule."} {
			if _, err := writer.PublishRuntimeLegacyRule(ctx, key.Tenant, reconciliationOwner, storage.RuleInput{Slug: slug, Body: body}); err != nil {
				t.Fatal(err)
			}
		}
		in := storage.RuleBinding{Project: key.Project, Slug: slug, Version: new(1), RequestID: "legacy-pin"}
		got := recoverMongoWorkerResult(t, writer, peer, "legacy binding", func(s *Store) (storage.RuleBinding, error) {
			return s.BindRuntimeLegacyRule(ctx, key, reconciliationOwner, in)
		}, func(_ storage.RuleBinding) {
			follow := storage.RuleBinding{Project: key.Project, Slug: slug, RequestID: "legacy-follow"}
			if _, err := peer.BindRuntimeLegacyRule(ctx, key, reconciliationOwner, follow); err != nil {
				t.Fatal(err)
			}
		})
		now, err := peer.ReadRuntimeLegacyRuleReferences(ctx, key, reconciliationOwner)
		if err != nil || got.Version == nil || *got.Version != 1 || len(now) != 1 || now[0].Version != 2 {
			t.Fatalf("recovery changed the current binding: %v", err)
		}
	})
	t.Run("rejected rule creation preserves explicit retry", func(t *testing.T) {
		ctx := t.Context()
		const tenant = "reconciliation"
		in := storage.RuleSetInput{Slug: "receipt-create-rejected", Name: "Uncommitted rule", RequestID: "create-rejected"}
		stop := rejectPlanControlCommit(t, writer)
		got, err := writer.CreateRuntimeRuleSet(ctx, tenant, reconciliationOwner, in, "{}")
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if got.Slug != "" {
			t.Fatal("unconfirmed creation returned a rule set")
		}
		_, err = peer.ReadRuntimeRuleDraft(ctx, tenant, reconciliationOwner, in.Slug)
		assertClaimFault(t, err, "NOT_FOUND")
		got, err = peer.CreateRuntimeRuleSet(ctx, tenant, reconciliationOwner, in, "{}")
		if err != nil || got.Slug != in.Slug {
			t.Fatalf("explicit retry did not create the rule set: %v", err)
		}
	})
}

func mongoRuleSetForRecovery(t *testing.T, store *Store, slug string) string {
	t.Helper()
	_, err := store.CreateRuntimeRuleSet(t.Context(), "reconciliation", reconciliationOwner, storage.RuleSetInput{
		Slug: slug, Name: "Rule receipt fixture"}, "{}")
	if err != nil {
		t.Fatal(err)
	}
	return slug
}

func mongoRuleDraftForRecovery(slug string) storage.RuleFileInput {
	return storage.RuleFileInput{RuleSet: slug, LogicalPath: "checks.md", Target: "all", MergeMode: "append",
		Body: "Run unit checks.", RequestID: "draft-first", ExpectedVersion: new(0)}
}

func mongoReadDraftForRecovery(t *testing.T, store *Store, tenant, slug string) storage.RuleSetDetails {
	t.Helper()
	draft, err := store.ReadRuntimeRuleDraft(t.Context(), tenant, reconciliationOwner, slug)
	if err != nil {
		t.Fatal(err)
	}
	return draft
}

func verifyMongoLockedOverrideReceipt(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key := reconciliationProject(t, writer, "locked-override-replay")
	const agent = "locked-override-agent"
	worker := createReconciliationAgent(t, writer, key, agent)
	repo, err := writer.LinkRuntimeRepository(ctx, key, reconciliationOwner, storage.RuntimeRepository{
		ID: "locked-override-repo", Project: key.Project, Remote: "example.test/mantis/locked-override", OpenSpecRoot: "openspec",
	})
	if err != nil {
		t.Fatal(err)
	}
	grant := storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{Project: key.Project, AgentID: agent},
		Resource: storage.ProjectRuleResource, ResourceID: key.Project, Action: storage.EditRuleOverride,
		Channel: storage.CredentialChannelMCP, ExpectedVersion: new(int64(0)), Enabled: new(true), RequestID: "grant-locked-override"}
	granted, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, reconciliationOwner, grant)
	if err != nil {
		t.Fatal(err)
	}
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	input := storage.RuleOverrideInput{Project: key.Project, RepositoryID: repo.ID, LogicalPath: "checks.md", Target: "codex",
		MergeMode: "append", Body: "Original delegated override.", ExpectedVersion: new(0), RequestID: "locked-override-original"}
	first, err := writer.WriteRuntimeRuleOverride(mcp, key, worker, input, false)
	if err != nil || first.Version != 1 {
		t.Fatalf("seed original override: %+v (%v)", first, err)
	}
	newer := input
	newer.Body, newer.RequestID, newer.ExpectedVersion = "Current owner override.", "locked-override-newer", &first.Version
	second, err := peer.WriteRuntimeRuleOverride(ctx, key, reconciliationOwner, newer, false)
	if err != nil || second.Version != 2 {
		t.Fatalf("seed newer override: %+v (%v)", second, err)
	}
	before := mongoPlanControlCursor(t, writer, key)
	session, err := writer.db.Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.EndSession(ctx)
	if err := session.StartTransaction(snapshotTransaction()); err != nil {
		t.Fatal(err)
	}
	tx := mongo.NewSessionContext(ctx, session)
	if _, err := writer.loadLeaseProject(tx, key, false); err != nil {
		t.Fatal(err)
	}
	limited, cancel := context.WithTimeout(mcp, time.Second)
	defer cancel()
	replay, err := peer.WriteRuntimeRuleOverride(limited, key, worker, input, false)
	if err != nil || replay.Version != first.Version || replay.Body != first.Body || replay.RepositoryID != repo.ID {
		t.Fatalf("delegated override replay under project write lock: %+v (%v)", replay, err)
	}
	changed := input
	changed.Body = "Changed replay input."
	_, err = peer.WriteRuntimeRuleOverride(limited, key, worker, changed, false)
	assertClaimFault(t, err, "CONFLICT")
	_, err = peer.WriteRuntimeRuleOverride(storage.WithCredentialRequestChannel(limited, storage.CredentialChannelREST), key, worker, input, false)
	assertClaimFault(t, err, "FORBIDDEN")
	if err := session.AbortTransaction(tx); err != nil {
		t.Fatal(err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
	grant.ExpectedVersion, grant.Enabled, grant.RequestID = &granted.Version, new(false), "revoke-locked-override"
	if _, err := writer.WriteRuntimeRuleGrant(ctx, key.Tenant, reconciliationOwner, grant); err != nil {
		t.Fatal(err)
	}
	before = mongoPlanControlCursor(t, writer, key)
	denied, err := peer.WriteRuntimeRuleOverride(mcp, key, worker, input, false)
	assertClaimFault(t, err, "FORBIDDEN")
	if denied.Version != 0 || denied.Body != "" {
		t.Fatal("revoked delegate received the original override response")
	}
	current, err := peer.ReadRuntimeRuleOverride(ctx, key, reconciliationOwner, storage.RuleOverrideQuery{
		Project: key.Project, RepositoryID: repo.ID, LogicalPath: input.LogicalPath, Target: input.Target,
	})
	if err != nil || current.Version != second.Version || current.Body != second.Body {
		t.Fatalf("replay changed the newer override: %+v (%v)", current, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}

func verifyMongoLockedRuleSetBindingReceipts(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key := reconciliationProject(t, writer, "locked-modern-binding")
	repo, err := writer.LinkRuntimeRepository(ctx, key, reconciliationOwner, storage.RuntimeRepository{
		ID: "locked-binding-repo", Project: key.Project, Remote: "example.test/mantis/locked-binding", OpenSpecRoot: "openspec",
	})
	if err != nil {
		t.Fatal(err)
	}
	slug := mongoRuleSetForRecovery(t, writer, "locked-modern-binding")
	if _, err := writer.WriteRuntimeRuleFile(ctx, key.Tenant, reconciliationOwner, mongoRuleDraftForRecovery(slug), "[]", false); err != nil {
		t.Fatal(err)
	}
	publish := storage.RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: new(0), RequestID: "locked-binding-publish"}
	if _, err := writer.ReleaseRuntimeRuleSet(ctx, key.Tenant, reconciliationOwner, publish, "{}", digestCredential(publish.RequestID)); err != nil {
		t.Fatal(err)
	}
	bind := storage.RuleSetBinding{Project: key.Project, RepositoryID: repo.ID, RuleSet: slug, PinnedRelease: new(1), Priority: 3, RequestID: "locked-bind"}
	unbind := bind
	unbind.RequestID = "locked-unbind"
	rebind := bind
	rebind.PinnedRelease, rebind.Priority, rebind.RequestID = nil, 8, "locked-rebind"
	steps := []struct {
		input  storage.RuleSetBinding
		remove bool
	}{{bind, false}, {unbind, true}, {rebind, false}}
	for _, step := range steps {
		if _, err := writer.SetRuntimeRuleBinding(ctx, key.Tenant, reconciliationOwner, step.input, step.remove); err != nil {
			t.Fatal(err)
		}
	}
	before := mongoPlanControlCursor(t, peer, key)
	unlock := lockMongoRuleBinding(t, writer, key, slug)
	limited, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for _, step := range steps[:2] {
		out, err := peer.SetRuntimeRuleBinding(limited, key.Tenant, reconciliationOwner, step.input, step.remove)
		if err != nil || out.RepositoryID != repo.ID || out.Priority != bind.Priority || out.PinnedRelease == nil || *out.PinnedRelease != 1 {
			t.Fatalf("replay rule binding %s under write locks: %+v (%v)", step.input.RequestID, out, err)
		}
	}
	_, err = peer.SetRuntimeRuleBinding(limited, key.Tenant, reconciliationOwner, unbind, false)
	assertClaimFault(t, err, "CONFLICT")
	unlock()
	rows, err := peer.ruleScopeBindings(ctx, keyForProject(key), repo.ID, slug)
	current := rows[ruleSetBindingID{Scope: keyForProject(key), Repository: repo.ID, Slug: slug}]
	if err != nil || len(rows) != 1 || current.Priority != rebind.Priority || current.PinnedRelease != nil {
		t.Fatalf("binding replay changed the latest repository selection: %+v (%v)", rows, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}

func verifyMongoLockedLegacyBindingReceipt(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key := reconciliationProject(t, writer, "locked-legacy-binding")
	for _, body := range []string{"Original legacy rule.", "Current legacy rule."} {
		if _, err := writer.PublishRuntimeLegacyRule(ctx, key.Tenant, reconciliationOwner, storage.RuleInput{Slug: "locked-legacy-binding", Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	bind := storage.RuleBinding{Project: key.Project, Slug: "locked-legacy-binding", Version: new(1), Priority: 3, RequestID: "locked-legacy-pin"}
	follow := bind
	follow.Version, follow.RequestID = nil, "locked-legacy-follow"
	for _, input := range []storage.RuleBinding{bind, follow} {
		if _, err := writer.BindRuntimeLegacyRule(ctx, key, reconciliationOwner, input); err != nil {
			t.Fatal(err)
		}
	}
	before := mongoPlanControlCursor(t, peer, key)
	unlock := lockMongoRuleBinding(t, writer, key, "")
	limited, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	out, err := peer.BindRuntimeLegacyRule(limited, key, reconciliationOwner, bind)
	if err != nil || out.Version == nil || *out.Version != 1 || out.Priority != bind.Priority {
		t.Fatalf("replay legacy rule binding under write lock: %+v (%v)", out, err)
	}
	follow.RequestID = bind.RequestID
	_, err = peer.BindRuntimeLegacyRule(limited, key, reconciliationOwner, follow)
	assertClaimFault(t, err, "CONFLICT")
	unlock()
	current, err := peer.ReadRuntimeLegacyRules(ctx, key, reconciliationOwner)
	if err != nil || len(current) != 1 || current[0].Version != 2 || current[0].Body != "Current legacy rule." {
		t.Fatalf("legacy binding replay replaced the newer selection: %+v (%v)", current, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}

func verifyMongoLockedRuleReleaseReceipt(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key := reconciliationProject(t, writer, "locked-rule-release")
	slug := mongoRuleSetForRecovery(t, writer, "locked-rule-release")
	draft := mongoRuleDraftForRecovery(slug)
	if _, err := writer.WriteRuntimeRuleFile(ctx, key.Tenant, reconciliationOwner, draft, "[]", false); err != nil {
		t.Fatal(err)
	}
	first := storage.RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: new(0), RequestID: "locked-release-first", Notes: "Original release"}
	fingerprint := digestCredential(first.Notes)
	original, err := writer.ReleaseRuntimeRuleSet(ctx, key.Tenant, reconciliationOwner, first, "{}", fingerprint)
	if err != nil || original.Release != 1 {
		t.Fatalf("seed rule release: %+v (%v)", original, err)
	}
	if _, err := writer.SetRuntimeRuleBinding(ctx, key.Tenant, reconciliationOwner,
		storage.RuleSetBinding{Project: key.Project, RuleSet: slug, RequestID: "locked-release-follow"}, false); err != nil {
		t.Fatal(err)
	}
	draft.Body, draft.ExpectedVersion, draft.RequestID = "Current release body.", new(1), "locked-release-draft-newer"
	if _, err := peer.WriteRuntimeRuleFile(ctx, key.Tenant, reconciliationOwner, draft, "[]", false); err != nil {
		t.Fatal(err)
	}
	latest := first
	latest.ExpectedRelease, latest.RequestID, latest.Notes = &original.Release, "locked-release-newer", "Current release"
	if out, err := peer.ReleaseRuntimeRuleSet(ctx, key.Tenant, reconciliationOwner, latest, "{}", digestCredential(latest.Notes)); err != nil || out.Release != 2 {
		t.Fatalf("seed newer release: %+v (%v)", out, err)
	}
	before := mongoPlanControlCursor(t, peer, key)
	unlock := lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
		if err := writer.admitTenantWrite(tx, tenantWriteLane(tenantWriteScope(key.Tenant))); err != nil {
			return err
		}
		_, err := writer.fenceRuleSet(tx, ruleSetID{Tenant: key.Tenant, Slug: slug})
		return err
	})
	limited, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	out, err := peer.ReleaseRuntimeRuleSet(limited, key.Tenant, reconciliationOwner, first, "{}", fingerprint)
	if err != nil || out.Release != 1 || out.Notes != original.Notes || !out.CreatedAt.Equal(original.CreatedAt) {
		t.Fatalf("release replay under the tenant write lock: %+v (%v)", out, err)
	}
	first.Notes = "Different release notes"
	_, err = peer.ReleaseRuntimeRuleSet(limited, key.Tenant, reconciliationOwner, first, "{}", digestCredential(first.Notes))
	assertClaimFault(t, err, "CONFLICT")
	unlock()
	current, err := peer.ReadRuntimeRuleRelease(ctx, key.Tenant, reconciliationOwner, slug, 0)
	if err != nil || current.Release != 2 || len(current.Files) != 1 || current.Files[0].Version != 2 || current.Files[0].Body != draft.Body {
		t.Fatalf("replay changed the newer release: %+v (%v)", current, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}

func verifyMongoLockedRuleSyncReceipt(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key := reconciliationProject(t, writer, "locked-rule-sync")
	const workerID = "locked-rule-sync-worker"
	worker := createReconciliationAgent(t, writer, key, workerID)
	scope := storage.RuleSyncScope{Project: key.Project, WorkspaceID: digestCredential("locked-rule-sync-workspace"), Machine: "Receipt test workspace", Target: "codex"}
	first := storage.RuleSyncReport{RuleSyncScope: scope, ExpectedRevision: new(int64(0)), RequestID: "locked-sync-first", ManifestDigest: digestCredential("original manifest")}
	manifest := first.ManifestDigest
	var renders int
	render := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
		renders++
		return manifest, nil
	}
	original, err := writer.WriteRuntimeRuleSync(ctx, key, worker, first, render)
	if err != nil || original.Revision != 1 {
		t.Fatalf("seed workspace receipt: %+v (%v)", original, err)
	}
	latest := first
	latest.ExpectedRevision, latest.RequestID, latest.ManifestDigest = &original.Revision, "locked-sync-newer", digestCredential("current manifest")
	manifest = latest.ManifestDigest
	if out, err := peer.WriteRuntimeRuleSync(ctx, key, worker, latest, render); err != nil || out.Revision != 2 {
		t.Fatalf("seed newer workspace receipt: %+v (%v)", out, err)
	}
	before := mongoPlanControlCursor(t, peer, key)
	unlock := lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
		if err := writer.admitTenantWrite(tx, tenantWriteLane(keyForProject(key))); err != nil {
			return err
		}
		_, err := writer.loadLeaseProject(tx, key, false)
		return err
	})
	limited, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	replay, err := peer.WriteRuntimeRuleSync(limited, key, worker, first, render)
	if err != nil || replay.Revision != 1 || replay.ManifestDigest != original.ManifestDigest || !replay.SyncedAt.Equal(original.SyncedAt) {
		t.Fatalf("workspace replay under the project write lock: %+v (%v)", replay, err)
	}
	_, err = peer.WriteRuntimeRuleSync(limited, key, "invalid-workspace-credential", first, render)
	assertClaimFault(t, err, "UNAUTHORIZED")
	first.ManifestDigest = latest.ManifestDigest
	_, err = peer.WriteRuntimeRuleSync(limited, key, worker, first, render)
	assertClaimFault(t, err, "CONFLICT")
	pending := latest
	pending.RequestID, pending.ExpectedRevision = "locked-sync-pending", new(int64(2))
	writeBudget, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	_, err = peer.WriteRuntimeRuleSync(writeBudget, key, worker, pending, render)
	assertClaimFault(t, err, "STORAGE_UNAVAILABLE")
	if renders != 2 {
		t.Fatalf("requests under write lock rendered the manifest %d extra times", renders-2)
	}
	unlock()
	current, err := peer.ReadRuntimeRuleSync(ctx, key, worker, scope, render)
	if err != nil || current.Receipt == nil || current.Receipt.Revision != 2 || current.Receipt.ManifestDigest != latest.ManifestDigest {
		t.Fatalf("replay changed the newer workspace receipt: %+v (%v)", current, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}

func lockMongoRuleBinding(t *testing.T, writer *Store, key storage.ProjectKey, slug string) func() {
	t.Helper()
	return lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
		if slug != "" {
			if _, err := writer.fenceRuleSet(tx, ruleSetID{Tenant: key.Tenant, Slug: slug}); err != nil {
				return err
			}
		}
		_, err := writer.loadLeaseProject(tx, key, false)
		return err
	})
}

func lockMongoReceiptMutation(t *testing.T, writer *Store, lock func(context.Context) error) func() {
	t.Helper()
	ctx := t.Context()
	session, err := writer.db.Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), transactionAbortTimeout)
		defer cancel()
		session.EndSession(cleanup)
	})
	if err := session.StartTransaction(snapshotTransaction()); err != nil {
		t.Fatal(err)
	}
	tx := mongo.NewSessionContext(ctx, session)
	if err := lock(tx); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		if err := session.AbortTransaction(tx); err != nil {
			t.Fatal(err)
		}
	}
}

func mongoDraftGrantForRecovery(key storage.ProjectKey, agent, slug string) storage.RuleGrantInput {
	return storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{Project: key.Project, AgentID: agent},
		Resource: storage.RuleSetResource, ResourceID: slug, Action: storage.EditRuleDraft,
		Channel: storage.CredentialChannelMCP, ExpectedVersion: new(int64(0)), Enabled: new(true), RequestID: "delegate-draft"}
}

func mongoDraftDelegate(t *testing.T, store *Store, key storage.ProjectKey, agent, slug string) storage.RuleGrantInput {
	t.Helper()
	in := mongoDraftGrantForRecovery(key, agent, slug)
	if _, err := store.WriteRuntimeRuleGrant(t.Context(), key.Tenant, reconciliationOwner, in); err != nil {
		t.Fatal(err)
	}
	return in
}
