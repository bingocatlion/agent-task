// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"context"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyMongoCredentialReadback(t *testing.T, writer, peer *Store) {
	t.Run("Agent creation recovers its active primary", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "create-agent-recovery")
		in := storage.RuntimeAgentCreation{RuntimeAgentDraft: storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: reconciliationOwner,
			ID: "created-agent", Name: "Created agent", Scope: "write", Credential: "fixture-key-for-created-agent"}, RequestID: "create-once"}
		before := mongoPlanControlCursor(t, peer, key)
		created := recoverMongoWorkerResult(t, writer, peer, "Agent creation", func(s *Store) (storage.RuntimeIssuedCredential, error) {
			return s.CreateRuntimeAgentWithReceipt(ctx, in)
		}, func(_ storage.RuntimeIssuedCredential) {
			next := in
			next.ID, next.Credential, next.RequestID = "other-agent", "fixture-key-for-other-agent", "create-other"
			if _, err := peer.CreateRuntimeAgentWithReceipt(ctx, next); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoAdmissionReceiptWhileLocked(t, writer, keyForProject(key), created, "CONFLICT",
			func(ctx context.Context, changed bool) (storage.RuntimeIssuedCredential, error) {
				replay := in
				if changed {
					replay.Name = "Different Agent"
				}
				return peer.CreateRuntimeAgentWithReceipt(ctx, replay)
			})
		if created.Actor.ID != in.ID || created.Generation != 1 || created.Token != in.Credential {
			t.Fatal("the original Agent credential was not restored")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("issuance recovers the active independent credential", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := mongoCredentialMutationFixture(t, writer, "issue")
		before := mongoPlanControlCursor(t, peer, key)
		issued := recoverMongoWorkerResult(t, writer, peer, "independent issuance", func(s *Store) (storage.RuntimeIssuedCredential, error) {
			return s.IssueRuntimeCredential(ctx, in)
		}, func(_ storage.RuntimeIssuedCredential) {
			next := in
			next.RequestID, next.NewCredential = "issue-next", "fixture-independent-successor"
			if _, err := peer.IssueRuntimeCredential(ctx, next); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoAdmissionReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), issued, "CONFLICT",
			func(ctx context.Context, changed bool) (storage.RuntimeIssuedCredential, error) {
				replay := in
				if changed {
					replay.Lifetime += time.Hour
				}
				return peer.IssueRuntimeCredential(ctx, replay)
			})
		if issued.Token != in.NewCredential || issued.Generation != 2 {
			t.Fatal("the original independent credential was not restored")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("issuance withholds a revoked credential", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := mongoCredentialMutationFixture(t, writer, "revoked-issue")
		before := mongoPlanControlCursor(t, peer, key)
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			issued, err := peer.IssueRuntimeCredential(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			revoke := in
			revoke.RequestID, revoke.TokenID = "revoke-original", issued.TokenID
			if err := peer.RevokeRuntimeCredential(ctx, revoke); err != nil {
				t.Fatal(err)
			}
		})
		defer stop()
		got, err := monitored.IssueRuntimeCredential(ctx, in)
		assertClaimFault(t, err, "CONFLICT")
		checkMongoAdmissionWhileLocked(t, writer, tenantWriteScope(key.Tenant), func(ctx context.Context) {
			refused, err := peer.IssueRuntimeCredential(ctx, in)
			assertClaimFault(t, err, "CONFLICT")
			if refused.Token != "" {
				t.Fatal("contended replay returned a revoked credential")
			}
		})
		if got.Token != "" {
			t.Fatal("issuance returned a revoked credential")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("rotation recovers the original primary", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := mongoCredentialMutationFixture(t, writer, "rotate")
		before := mongoPlanControlCursor(t, peer, key)
		rotated := recoverMongoWorkerResult(t, writer, peer, "primary rotation", func(s *Store) (storage.RuntimeCredentialRotation, error) {
			return s.RotateRuntimeAgent(ctx, in)
		}, func(_ storage.RuntimeCredentialRotation) {})
		verifyMongoAdmissionReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), rotated, "CONFLICT",
			func(ctx context.Context, changed bool) (storage.RuntimeCredentialRotation, error) {
				replay := in
				if changed {
					replay.Grace = time.Minute
				}
				return peer.RotateRuntimeAgent(ctx, replay)
			})
		if rotated.Token != in.NewCredential || rotated.Generation != 2 {
			t.Fatal("the original primary was not restored")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
	})
	t.Run("rotation withholds a superseded primary", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := mongoCredentialMutationFixture(t, writer, "rotate-stale")
		before := mongoPlanControlCursor(t, peer, key)
		next := in
		next.RequestID, next.NewCredential, next.Grace = "rotate-next", "fixture-new-primary-successor", time.Minute
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			if _, err := peer.RotateRuntimeAgent(ctx, next); err != nil {
				t.Fatal(err)
			}
		})
		defer stop()
		got, err := monitored.RotateRuntimeAgent(ctx, in)
		assertClaimFault(t, err, "CONFLICT")
		checkMongoAdmissionWhileLocked(t, writer, tenantWriteScope(key.Tenant), func(ctx context.Context) {
			refused, err := peer.RotateRuntimeAgent(ctx, in)
			assertClaimFault(t, err, "CONFLICT")
			if refused.Token != "" {
				t.Fatal("contended replay returned a superseded primary")
			}
		})
		if got.Token != "" {
			t.Fatal("rotation returned a superseded primary")
		}
		active, err := peer.RotateRuntimeAgent(ctx, next)
		if err != nil || active.Generation != 3 || active.Token != next.NewCredential {
			t.Fatalf("the current primary was changed: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("renewal preserves the later expiry", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := mongoCredentialMutationFixture(t, writer, "renew")
		primary, err := writer.RotateRuntimeAgent(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		before := mongoPlanControlCursor(t, peer, key)
		in.RequestID, in.Lifetime = "renew-first", 2*time.Hour
		var later storage.RuntimeCredentialMetadata
		renewed := recoverMongoWorkerResult(t, writer, peer, "renewal", func(s *Store) (storage.RuntimeCredentialMetadata, error) {
			return s.RenewRuntimeAgent(ctx, in)
		}, func(_ storage.RuntimeCredentialMetadata) {
			next := in
			next.RequestID, next.Lifetime = "renew-next", 3*time.Hour
			var err error
			later, err = peer.RenewRuntimeAgent(ctx, next)
			if err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoAdmissionReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), renewed, "CONFLICT",
			func(ctx context.Context, changed bool) (storage.RuntimeCredentialMetadata, error) {
				replay := in
				if changed {
					replay.Lifetime += 30 * time.Minute
				}
				return peer.RenewRuntimeAgent(ctx, replay)
			})
		list, err := peer.ListRuntimeCredentials(ctx, in, 0)
		if err != nil || len(list) < 1 || renewed.TokenID != primary.TokenID || !renewed.Expires.Before(later.Expires) ||
			list[0].TokenID != primary.TokenID || !list[0].Expires.Equal(later.Expires) {
			t.Fatalf("recovery changed the later expiry: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("revocation preserves a new credential", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := mongoCredentialMutationFixture(t, writer, "revoke")
		issued, err := writer.IssueRuntimeCredential(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		before := mongoPlanControlCursor(t, peer, key)
		revoke := in
		revoke.RequestID, revoke.TokenID = "revoke-first", issued.TokenID
		next := in
		next.RequestID, next.NewCredential = "issue-after-revoke", "fixture-live-after-revocation"
		var successor storage.RuntimeIssuedCredential
		recoverMongoWorkerResult(t, writer, peer, "revocation", func(s *Store) (struct{}, error) {
			return struct{}{}, s.RevokeRuntimeCredential(ctx, revoke)
		}, func(_ struct{}) {
			var err error
			successor, err = peer.IssueRuntimeCredential(ctx, next)
			if err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoAdmissionReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), struct{}{}, "CONFLICT",
			func(ctx context.Context, changed bool) (struct{}, error) {
				replay := revoke
				if changed {
					replay.TokenID = successor.TokenID
				}
				return struct{}{}, peer.RevokeRuntimeCredential(ctx, replay)
			})
		_, err = peer.AuthenticateRuntime(ctx, key.Tenant, issued.Token)
		assertClaimFault(t, err, "UNAUTHORIZED")
		if _, err := peer.AuthenticateRuntime(ctx, key.Tenant, next.NewCredential); err != nil {
			t.Fatal(err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("deactivation preserves a later reactivation", func(t *testing.T) {
		ctx := t.Context()
		key, in, original := mongoCredentialMutationFixture(t, writer, "deactivate")
		before := mongoPlanControlCursor(t, peer, key)
		disable := storage.RuntimeAgentDeactivation{Tenant: key.Tenant, AgentID: in.AgentID, OwnerCredential: in.OwnerCredential, RequestID: "disable-first"}
		recoverMongoWorkerResult(t, writer, peer, "deactivation", func(s *Store) (struct{}, error) {
			return struct{}{}, s.DeactivateRuntimeAgent(ctx, disable)
		}, func(_ struct{}) {
			if _, err := peer.RotateRuntimeAgent(ctx, in); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoAdmissionReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), struct{}{}, "UNAUTHORIZED",
			func(ctx context.Context, changed bool) (struct{}, error) {
				replay := disable
				if changed {
					replay.OwnerCredential = "fixture-invalid-owner-credential"
				}
				return struct{}{}, peer.DeactivateRuntimeAgent(ctx, replay)
			})
		_, err := peer.AuthenticateRuntime(ctx, key.Tenant, original)
		assertClaimFault(t, err, "UNAUTHORIZED")
		if _, err := peer.AuthenticateRuntime(ctx, key.Tenant, in.NewCredential); err != nil {
			t.Fatal(err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("grant mutation preserves a later grant version", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := mongoCredentialMutationFixture(t, writer, "grant")
		target := storage.ProjectKey{Tenant: key.Tenant, Project: key.Project + "-secondary"}
		if _, err := writer.CreateRuntimeProject(ctx, target, in.OwnerCredential, "done"); err != nil {
			t.Fatal(err)
		}
		before := mongoPlanControlCursor(t, peer, target)
		in.Project = target.Project
		first := storage.AgentProjectGrant{Enabled: true, Scope: "read"}
		got := recoverMongoWorkerResult(t, writer, peer, "project grant", func(s *Store) (storage.AgentProjectGrant, error) {
			return s.PutRuntimeProjectGrant(ctx, in, first, 0)
		}, func(prior storage.AgentProjectGrant) {
			next := in
			next.RequestID = "grant-next"
			if _, err := peer.PutRuntimeProjectGrant(ctx, next, storage.AgentProjectGrant{Enabled: true, Scope: "write"}, prior.Version); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoAdmissionReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), got, "CONFLICT",
			func(ctx context.Context, changed bool) (storage.AgentProjectGrant, error) {
				replay := first
				if changed {
					replay.Scope = "write"
				}
				return peer.PutRuntimeProjectGrant(ctx, in, replay, 0)
			})
		grants, err := peer.ListRuntimeProjectGrants(ctx, in)
		if err != nil || got.Scope != "read" || len(grants) != 2 {
			t.Fatalf("could not inspect original and current grant: %v", err)
		}
		for _, grant := range grants {
			if grant.Project == target.Project && grant.Scope == "write" && !grant.Reviewer && grant.Version == got.Version+1 {
				assertMongoWorkerEventDelta(t, peer, target, before, 2)
				return
			}
		}
		t.Fatal("recovery changed the later grant")
	})
	t.Run("rejected issuance commit requires an explicit retry", func(t *testing.T) {
		key, in, _ := mongoCredentialMutationFixture(t, writer, "rejected")
		before := mongoPlanControlCursor(t, peer, key)
		stop := rejectPlanControlCommit(t, writer)
		out, err := writer.IssueRuntimeCredential(t.Context(), in)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if out.Token != "" {
			t.Fatal("returned an uncommitted credential")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
		out, err = peer.IssueRuntimeCredential(t.Context(), in)
		if err != nil || out.Generation != 2 || out.Token != in.NewCredential {
			t.Fatalf("explicit retry could not issue the credential: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
	})
}

func mongoCredentialMutationFixture(t *testing.T, store *Store, suffix string) (storage.ProjectKey, storage.RuntimeCredentialChange, string) {
	t.Helper()
	key := reconciliationProject(t, store, "credential-"+suffix)
	original := "fixture-original-credential-" + suffix
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: "agent-" + suffix,
		OwnerCredential: reconciliationOwner, NewCredential: "fixture-issued-credential-" + suffix,
		Lifetime: time.Hour, Channel: storage.CredentialChannelBoth, RequestID: "credential-first"}
	_, _, err := store.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: reconciliationOwner,
		ID: in.AgentID, Scope: "write", Name: "Credential tester", Credential: original})
	if err != nil {
		t.Fatal(err)
	}
	return key, in, original
}
