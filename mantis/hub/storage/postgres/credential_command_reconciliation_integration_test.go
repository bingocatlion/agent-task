// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

const credentialFixtureTenant = "credential-readback"
const credentialFixtureOwner = "postgres-test-credential-readback-owner"

func verifyPostgresCredentialReadback(t *testing.T, writer, peer *Schema) {
	t.Helper()
	if err := writer.BootstrapRuntimeOwner(t.Context(), credentialFixtureTenant, credentialFixtureOwner); err != nil {
		t.Fatal(err)
	}
	t.Run("Agent creation recovers only the original active primary", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, credentialFixtureTenant, credentialFixtureOwner, "create-agent")
		in := storage.RuntimeAgentCreation{RuntimeAgentDraft: postgresCredentialDraft(key, "first-agent"), RequestID: "agent-first"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeIssuedCredential, error) {
			return s.createRuntimeAgentWithReceiptOn(ctx, pool, in)
		}, func(storage.RuntimeIssuedCredential) {
			next := storage.RuntimeAgentCreation{RuntimeAgentDraft: postgresCredentialDraft(key, "other-agent"), RequestID: "agent-next"}
			if _, err := peer.CreateRuntimeAgentWithReceipt(ctx, next); err != nil {
				t.Fatal(err)
			}
		})
		if original.Token != in.Credential || original.TokenID != in.ID || original.Actor.ID != in.ID || original.Generation != 1 {
			t.Fatal("the readback did not return the originally issued primary")
		}
		if err := writer.CheckRuntimeProjectRead(ctx, key, original.Token); err != nil {
			t.Fatal(err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_created", 2)
	})
	t.Run("independent issuance keeps both independently issued tokens", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := postgresCredentialMutationFixture(t, writer, "issue")
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeIssuedCredential, error) {
			return s.issueRuntimeCredentialOn(ctx, pool, in)
		}, func(storage.RuntimeIssuedCredential) {
			next := in
			next.RequestID, next.NewCredential = "issue-next", "postgres-fixture-independent-next"
			if _, err := peer.IssueRuntimeCredential(ctx, next); err != nil {
				t.Fatal(err)
			}
			if err := peer.CheckRuntimeProjectRead(ctx, key, next.NewCredential); err != nil {
				t.Fatal(err)
			}
		})
		if original.Token != in.NewCredential || original.TokenID == "" || original.Generation != 2 {
			t.Fatal("the first independent credential was not restored")
		}
		if err := peer.CheckRuntimeProjectRead(ctx, key, original.Token); err != nil {
			t.Fatal(err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_issued", 2)
	})

	t.Run("rotation restores the new primary and the original grace deadline", func(t *testing.T) {
		ctx := t.Context()
		key, in, predecessor := postgresCredentialMutationFixture(t, writer, "rotate")
		in.Grace = time.Minute
		rotated := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeCredentialRotation, error) {
			return s.rotateRuntimeAgentOn(ctx, pool, in)
		}, func(storage.RuntimeCredentialRotation) {})
		if rotated.Token != in.NewCredential || rotated.Generation != 2 || rotated.PreviousExpiresAt == nil {
			t.Fatal("readback did not restore the original rotation and grace deadline")
		}
		for _, credential := range []string{rotated.Token, predecessor} {
			if err := peer.CheckRuntimeProjectRead(ctx, key, credential); err != nil {
				t.Fatal(err)
			}
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_rotated", 1)
	})

	t.Run("renewal recovery preserves the more recent expiry", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := postgresCredentialMutationFixture(t, writer, "renew")
		primary, err := writer.RotateRuntimeAgent(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		in.RequestID, in.Lifetime = "renew-first", 2*time.Hour
		var later storage.RuntimeCredentialMetadata
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeCredentialMetadata, error) {
			return s.renewRuntimeAgentOn(ctx, pool, in)
		}, func(storage.RuntimeCredentialMetadata) {
			next := in
			next.RequestID, next.Lifetime = "renew-next", 3*time.Hour
			var err error
			later, err = peer.RenewRuntimeAgent(ctx, next)
			if err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ListRuntimeCredentials(ctx, in, 0)
		if err != nil || len(current) == 0 || current[0].TokenID != primary.TokenID || !current[0].Expires.Equal(later.Expires) ||
			original.TokenID != primary.TokenID || !original.Expires.Before(later.Expires) {
			t.Fatalf("recovery of the original expiry changed the later renewal: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_renewed", 2)
	})

	t.Run("single-token revocation keeps the later independent credential", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := postgresCredentialMutationFixture(t, writer, "revoke")
		first, err := writer.IssueRuntimeCredential(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		revoke := in
		revoke.RequestID, revoke.TokenID = "revoke-once", first.TokenID
		next := in
		next.RequestID, next.NewCredential = "issue-after-revoke", "postgres-fixture-token-after-revoke"
		var later storage.RuntimeIssuedCredential
		recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (struct{}, error) {
			return struct{}{}, s.revokeRuntimeCredentialOn(ctx, pool, revoke)
		}, func(struct{}) {
			var err error
			later, err = peer.IssueRuntimeCredential(ctx, next)
			if err != nil {
				t.Fatal(err)
			}
		})
		revoke.TokenID = later.TokenID
		assertPostgresReviewFault(t, peer.RevokeRuntimeCredential(ctx, revoke), "CONFLICT")
		assertPostgresReviewFault(t, peer.CheckRuntimeProjectRead(ctx, key, first.Token), "UNAUTHORIZED")
		if err := peer.CheckRuntimeProjectRead(ctx, key, later.Token); err != nil {
			t.Fatal(err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_revoked", 1)
	})

	t.Run("deactivation recovery preserves the later reactivation", func(t *testing.T) {
		ctx := t.Context()
		key, in, predecessor := postgresCredentialMutationFixture(t, writer, "deactivate")
		disable := storage.RuntimeAgentDeactivation{Tenant: in.Tenant, AgentID: in.AgentID,
			OwnerCredential: in.OwnerCredential, RequestID: "disable-once"}
		recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (struct{}, error) {
			return struct{}{}, s.deactivateRuntimeAgentOn(ctx, pool, disable)
		}, func(struct{}) {
			if _, err := peer.RotateRuntimeAgent(ctx, in); err != nil {
				t.Fatal(err)
			}
		})
		assertPostgresReviewFault(t, peer.CheckRuntimeProjectRead(ctx, key, predecessor), "UNAUTHORIZED")
		if err := peer.CheckRuntimeProjectRead(ctx, key, in.NewCredential); err != nil {
			t.Fatal(err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_revoked", 1)
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_rotated", 1)
	})

	t.Run("grant recovery retains a later revocation and leaves the token revoked", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := postgresCredentialMutationFixture(t, writer, "grant")
		target := newPostgresReadbackProject(t, writer, key.Tenant, in.OwnerCredential, key.Project+"-secondary")
		in.Project = target.Project
		first := storage.AgentProjectGrant{Enabled: true, Scope: "read"}
		var scoped storage.RuntimeIssuedCredential
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.AgentProjectGrant, error) {
			return s.putRuntimeProjectGrantOn(ctx, pool, in, first, 0)
		}, func(prior storage.AgentProjectGrant) {
			next := in
			next.RequestID = "token-before-grant-revocation"
			var err error
			scoped, err = peer.IssueRuntimeCredential(ctx, next)
			if err != nil {
				t.Fatal(err)
			}
			if err := peer.CheckRuntimeProjectRead(ctx, target, scoped.Token); err != nil {
				t.Fatal(err)
			}
			next.RequestID = "revoke-grant"
			if _, err := peer.PutRuntimeProjectGrant(ctx, next, storage.AgentProjectGrant{Enabled: false}, prior.Version); err != nil {
				t.Fatal(err)
			}
		})
		assertPostgresReviewFault(t, peer.CheckRuntimeProjectRead(ctx, target, scoped.Token), "UNAUTHORIZED")
		if !original.Enabled || original.Scope != "read" || original.Version != 1 {
			t.Fatalf("incorrect historical grant acknowledgment: %+v", original)
		}
		grants, err := peer.ListRuntimeProjectGrants(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		for _, grant := range grants {
			if grant.Project == target.Project && grant.Version == 2 && !grant.Enabled {
				assertPostgresReadbackEvents(t, peer, target, "agent_project_grant_updated", 1)
				assertPostgresReadbackEvents(t, peer, target, "agent_project_grant_revoked", 1)
				return
			}
		}
		t.Fatal("grant readback did not retain the committed revocation")
	})

	verifyPostgresCredentialDenials(t, writer, peer)
}

func verifyPostgresCredentialDenials(t *testing.T, writer, peer *Schema) {
	t.Helper()
	t.Run("creation readback withholds a replaced primary", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, credentialFixtureTenant, credentialFixtureOwner, "create-stale")
		in := storage.RuntimeAgentCreation{RuntimeAgentDraft: postgresCredentialDraft(key, "stale-create-agent"), RequestID: "create-stale"}
		next := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: in.ID,
			OwnerCredential: in.OwnerCredential, RequestID: "replace-created-primary", NewCredential: "postgres-fixture-replaced-creation",
			Lifetime: time.Hour}
		out, err := writer.createRuntimeAgentWithReceiptOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			if _, err := peer.RotateRuntimeAgent(ctx, next); err != nil {
				t.Fatal(err)
			}
		}}, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		if out.Token != "" || out.TokenID != "" {
			t.Fatal("creation readback disclosed the obsolete primary")
		}
		if err := peer.CheckRuntimeProjectRead(ctx, key, next.NewCredential); err != nil {
			t.Fatal(err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_created", 1)
	})

	t.Run("issuance readback withholds a revoked independent token", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := postgresCredentialMutationFixture(t, writer, "stale-issue")
		out, err := writer.issueRuntimeCredentialOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			issued, err := peer.IssueRuntimeCredential(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			revoke := in
			revoke.RequestID, revoke.TokenID = "revoke-just-issued", issued.TokenID
			if err := peer.RevokeRuntimeCredential(ctx, revoke); err != nil {
				t.Fatal(err)
			}
		}}, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		if out.Token != "" || out.TokenID != "" {
			t.Fatal("issuance readback disclosed the revoked token")
		}
		assertPostgresReviewFault(t, peer.CheckRuntimeProjectRead(ctx, key, in.NewCredential), "UNAUTHORIZED")
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_issued", 1)
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_revoked", 1)
	})

	t.Run("rotation readback withholds a superseded primary during grace", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := postgresCredentialMutationFixture(t, writer, "stale-rotation")
		next := in
		next.RequestID, next.NewCredential, next.Grace = "rotate-next", "postgres-fixture-token-after-rotation", time.Minute
		var successor storage.RuntimeCredentialRotation
		out, err := writer.rotateRuntimeAgentOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			var err error
			successor, err = peer.RotateRuntimeAgent(ctx, next)
			if err != nil {
				t.Fatal(err)
			}
		}}, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		if out.Token != "" || out.TokenID != "" || successor.Generation != 3 || successor.PreviousExpiresAt == nil {
			t.Fatal("rotation readback disclosed a superseded primary or changed the later rotation")
		}
		// A grace-period token can still authenticate but cannot be reissued by readback.
		if err := peer.CheckRuntimeProjectRead(ctx, key, in.NewCredential); err != nil {
			t.Fatal(err)
		}
		if err := peer.CheckRuntimeProjectRead(ctx, key, successor.Token); err != nil {
			t.Fatal(err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_rotated", 2)
	})

	t.Run("uncommitted issuance waits for an explicit retry", func(t *testing.T) {
		ctx := t.Context()
		key, in, _ := postgresCredentialMutationFixture(t, writer, "issue-rollback")
		out, err := writer.issueRuntimeCredentialOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, in)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.Token != "" || out.TokenID != "" {
			t.Fatal("uncommitted issuance disclosed the provisional credential")
		}
		tokens, err := peer.ListRuntimeCredentials(ctx, in, 0)
		if err != nil || len(tokens) != 1 || tokens[0].Independent {
			t.Fatalf("readback issued a credential without a matching receipt: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_issued", 0)
		out, err = peer.IssueRuntimeCredential(ctx, in)
		if err != nil || out.Generation != 2 || out.Token != in.NewCredential {
			t.Fatalf("explicit retry could not issue the original credential: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_issued", 1)
	})

	t.Run("readback denies a revoked Owner credential", func(t *testing.T) {
		ctx := t.Context()
		const tenant, owner = "credential-owner-revoked", "postgres-fixture-revoked-owner-bearer"
		if err := writer.BootstrapRuntimeOwner(ctx, tenant, owner); err != nil {
			t.Fatal(err)
		}
		key := newPostgresReadbackProject(t, writer, tenant, owner, "owner-revoked")
		in := storage.RuntimeAgentCreation{RuntimeAgentDraft: postgresCredentialDraft(key, "owner-revoked-agent"), RequestID: "created-before-revoke"}
		in.OwnerCredential = owner
		out, err := writer.createRuntimeAgentWithReceiptOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			tag, err := peer.pool.Exec(ctx, `UPDATE mantis.agent_tokens SET revoked_at=clock_timestamp()
				WHERE tenant_id=$1 AND token_hash=$2 AND revoked_at IS NULL`, tenant, credentialDigest(owner))
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("fixture could not withdraw Owner authorization: %v", err)
			}
		}}, in)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		if out.Token != "" || out.TokenID != "" {
			t.Fatal("revoked Owner received the Agent's credential")
		}
		assertPostgresReadbackEvents(t, peer, key, "agent_created", 1)
		if err := peer.CheckRuntimeProjectRead(ctx, key, in.Credential); err != nil {
			t.Fatal(err)
		}
	})

}

func postgresCredentialDraft(key storage.ProjectKey, id string) storage.RuntimeAgentDraft {
	return storage.RuntimeAgentDraft{ProjectKey: key, ID: id, Name: "Credential test Agent", Scope: "write",
		OwnerCredential: credentialFixtureOwner, Credential: "postgres-fixture-primary-" + id}
}

func postgresCredentialMutationFixture(t *testing.T, s *Schema, suffix string) (storage.ProjectKey, storage.RuntimeCredentialChange, string) {
	t.Helper()
	key := newPostgresReadbackProject(t, s, credentialFixtureTenant, credentialFixtureOwner, "credential-"+suffix)
	draft := postgresCredentialDraft(key, "agent-"+suffix)
	if _, _, err := s.CreateRuntimeAgent(t.Context(), draft); err != nil {
		t.Fatal(err)
	}
	return key, storage.RuntimeCredentialChange{
		Tenant: key.Tenant, Project: key.Project, AgentID: draft.ID, OwnerCredential: credentialFixtureOwner,
		NewCredential: "postgres-fixture-issued-" + suffix, Lifetime: time.Hour,
		Channel: storage.CredentialChannelBoth, RequestID: "credential-first",
	}, draft.Credential
}
