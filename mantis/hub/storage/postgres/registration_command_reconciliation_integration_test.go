// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

const registrationFixtureTenant = "registration-readback"
const registrationFixtureOwner = "postgres-test-registration-readback-owner"

func verifyPostgresRegistrationReadback(t *testing.T, writer, peer *Schema) {
	t.Helper()
	if err := writer.BootstrapRuntimeOwner(t.Context(), registrationFixtureTenant, registrationFixtureOwner); err != nil {
		t.Fatal(err)
	}
	t.Run("issuance recovers only the original unused invitation", func(t *testing.T) {
		ctx := t.Context()
		key, draft := postgresRegistrationDraft(t, writer, "issue", false)
		issued := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeIssuedEnrollment, error) {
			return s.createRuntimeEnrollmentWithReceiptOn(ctx, pool, draft)
		}, func(storage.RuntimeIssuedEnrollment) {
			next := draft
			next.RequestID, next.Code = "invite-next", credentialDigest("postgres-fixture-invitation-next")
			issuePostgresRegistrationInvite(t, peer, next)
		})
		if issued.Code != draft.Code || issued.Expires.IsZero() {
			t.Fatal("readback did not recover the original invitation")
		}
		assertPostgresReadbackEvents(t, peer, key, "enrollment_issued", 2)
	})
	t.Run("direct enrollment returns the original primary without consuming twice", func(t *testing.T) {
		ctx := t.Context()
		key, draft := postgresRegistrationDraft(t, writer, "direct", false)
		issuePostgresRegistrationInvite(t, writer, draft)
		in := storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: postgresRegistrationInput(key, draft), RequestID: "enroll-first"}
		claimed := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeRegistrationCredential, error) {
			return s.enrollRuntimeAgentWithReceiptOn(ctx, pool, in)
		}, func(storage.RuntimeRegistrationCredential) {})
		if claimed.Actor.ID != in.ID || claimed.Token != in.Credential {
			t.Fatal("direct enrollment did not recover its original credential")
		}
		if err := peer.CheckRuntimeProjectRead(ctx, key, claimed.Token); err != nil {
			t.Fatal(err)
		}
		wrong := in
		wrong.Proof = credentialDigest("different-direct-enrollment-proof")
		_, err := peer.EnrollRuntimeAgentWithReceipt(ctx, wrong)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		other := in
		other.RequestID, other.ID, other.Credential = "second-use", "different-agent", "postgres-fixture-another-primary"
		_, err = peer.EnrollRuntimeAgentWithReceipt(ctx, other)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		assertPostgresReadbackEvents(t, peer, key, "agent_enrolled", 1)
	})

	t.Run("submission recovery preserves the later approval", func(t *testing.T) {
		ctx := t.Context()
		key, draft := postgresRegistrationDraft(t, writer, "submit", true)
		issuePostgresRegistrationInvite(t, writer, draft)
		in := storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: postgresRegistrationInput(key, draft), RequestID: "submit-first"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RegistrationReference, error) {
			return s.beginRuntimeRegistrationOn(ctx, pool, in)
		}, func(prior storage.RegistrationReference) {
			approvePostgresRegistration(t, peer, key, prior.ID)
		})
		current := postgresRegistrationInboxItem(t, peer, key, in.ID)
		if original.ID != in.ID || current.State != registrationApproved {
			t.Fatalf("submission recovery altered the later state: %s", current.State)
		}
		wrong := in
		wrong.Proof = credentialDigest("different-registration-submission-proof")
		_, err := peer.BeginRuntimeRegistration(ctx, wrong)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		different := in
		different.Name = "Different Agent name"
		_, err = peer.BeginRuntimeRegistration(ctx, different)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "registration_pending", 1)
		assertPostgresReadbackEvents(t, peer, key, "registration_approved", 1)
	})

	t.Run("approval recovery preserves the later credential claim", func(t *testing.T) {
		ctx := t.Context()
		key, claim := postgresPendingRegistration(t, writer, "approve")
		decision := storage.RegistrationDecisionCommand{ID: claim.ID, State: registrationApproved, RequestID: "approval-first"}
		approved := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeRegistration, error) {
			return s.decideRuntimeRegistrationOn(ctx, pool, key, registrationFixtureOwner, decision)
		}, func(storage.RuntimeRegistration) {
			issued, err := peer.ClaimRuntimeRegistration(ctx, claim)
			if err != nil || issued.Token != claim.Credential {
				t.Fatalf("peer could not claim the approved registration: %v", err)
			}
		})
		current := postgresRegistrationInboxItem(t, peer, key, claim.ID)
		if approved.State != registrationApproved || current.State != registrationClaimed {
			t.Fatalf("decision recovery altered the later claim: %s", current.State)
		}
		decision.State = registrationRejected
		_, err := peer.DecideRuntimeRegistration(ctx, key, registrationFixtureOwner, decision)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "registration_approved", 1)
		assertPostgresReadbackEvents(t, peer, key, "registration_claimed", 1)
	})

	t.Run("claim recovers exactly one primary for the original proof and request", func(t *testing.T) {
		ctx := t.Context()
		key, claim := postgresPendingRegistration(t, writer, "claim")
		approvePostgresRegistration(t, writer, key, claim.ID)
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeRegistrationCredential, error) {
			return s.claimRuntimeRegistrationOn(ctx, pool, claim)
		}, func(storage.RuntimeRegistrationCredential) {})
		if original.Token != claim.Credential || original.Actor.ID != claim.ID {
			t.Fatal("readback did not recover the original claimed primary")
		}
		retry := claim
		retry.Credential = "postgres-fixture-retry-new-random-token"
		replayed, err := peer.ClaimRuntimeRegistration(ctx, retry)
		if err != nil || replayed != original {
			t.Fatalf("the same proof and request did not replay the original response: %v", err)
		}
		wrong := claim
		wrong.Proof = credentialDigest("different-registration-claim-proof")
		_, err = peer.ClaimRuntimeRegistration(ctx, wrong)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		retry.RequestID = "claim-again"
		_, err = peer.ClaimRuntimeRegistration(ctx, retry)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReviewFault(t, peer.CheckRuntimeProjectRead(ctx, key, retry.Credential), "UNAUTHORIZED")
		assertPostgresReadbackEvents(t, peer, key, "registration_claimed", 1)
	})

	verifyPostgresRegistrationDenials(t, writer, peer)
}

func verifyPostgresRegistrationDenials(t *testing.T, writer, peer *Schema) {
	t.Helper()
	t.Run("issuance withholds an invitation consumed after commit", func(t *testing.T) {
		ctx := t.Context()
		key, draft := postgresRegistrationDraft(t, writer, "invite-consumed", false)
		use := postgresRegistrationInput(key, draft)
		issued, err := writer.createRuntimeEnrollmentWithReceiptOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			if _, err := peer.EnrollRuntimeAgentWithReceipt(ctx, storage.RuntimeDirectEnrollment{
				RuntimeEnrollmentUse: use, RequestID: "consumed-after-issue",
			}); err != nil {
				t.Fatal(err)
			}
		}}, draft)
		assertPostgresReviewFault(t, err, "CONFLICT")
		if issued != (storage.RuntimeIssuedEnrollment{}) {
			t.Fatal("issuance readback disclosed a consumed invitation")
		}
		assertPostgresReadbackEvents(t, peer, key, "enrollment_issued", 1)
		assertPostgresReadbackEvents(t, peer, key, "agent_enrolled", 1)
	})

	t.Run("enrollment readback denies a primary superseded during grace", func(t *testing.T) {
		ctx := t.Context()
		key, draft := postgresRegistrationDraft(t, writer, "direct-rotated", false)
		issuePostgresRegistrationInvite(t, writer, draft)
		in := storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: postgresRegistrationInput(key, draft), RequestID: "enroll-first"}
		var later storage.RuntimeCredentialRotation
		got, err := writer.enrollRuntimeAgentWithReceiptOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			later = rotatePostgresRegisteredPrimary(t, peer, key, in.ID)
		}}, in)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		if got != (storage.RuntimeRegistrationCredential{}) {
			t.Fatal("readback disclosed the superseded enrollment credential")
		}
		assertPostgresRegistrationTokensActive(t, peer, key, in.Credential, later.Token)
		assertPostgresReadbackEvents(t, peer, key, "agent_enrolled", 1)
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_rotated", 1)
	})

	t.Run("claim readback denies a primary superseded during grace", func(t *testing.T) {
		ctx := t.Context()
		key, in := postgresPendingRegistration(t, writer, "claim-rotated")
		approvePostgresRegistration(t, writer, key, in.ID)
		var later storage.RuntimeCredentialRotation
		got, err := writer.claimRuntimeRegistrationOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			later = rotatePostgresRegisteredPrimary(t, peer, key, in.ID)
		}}, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		if got != (storage.RuntimeRegistrationCredential{}) {
			t.Fatal("readback disclosed the superseded claimed credential")
		}
		assertPostgresRegistrationTokensActive(t, peer, key, in.Credential, later.Token)
		assertPostgresReadbackEvents(t, peer, key, "registration_claimed", 1)
		assertPostgresReadbackEvents(t, peer, key, "agent_credential_rotated", 1)
	})

	t.Run("claim readback honors the registration deadline", func(t *testing.T) {
		ctx := t.Context()
		key, in := postgresPendingRegistration(t, writer, "claim-expired")
		approvePostgresRegistration(t, writer, key, in.ID)
		got, err := writer.claimRuntimeRegistrationOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			tag, err := peer.pool.Exec(ctx, `UPDATE mantis.agent_registrations SET created_at=created_at-interval '1 day',
				expires_at=expires_at-interval '1 day',updated_at=updated_at-interval '1 day'
				WHERE tenant_id=$1 AND project_id=$2 AND registration_id=$3`, key.Tenant, key.Project, in.ID)
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("fixture did not advance the registration deadline: %v", err)
			}
		}}, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		if got != (storage.RuntimeRegistrationCredential{}) {
			t.Fatal("readback returned the credential after the registration deadline")
		}
		assertPostgresRegistrationTokensActive(t, peer, key, in.Credential)
		assertPostgresReadbackEvents(t, peer, key, "registration_claimed", 1)
	})

	t.Run("uncommitted submission and claim wait for explicit retries", func(t *testing.T) {
		ctx := t.Context()
		key, draft := postgresRegistrationDraft(t, writer, "uncommitted", true)
		issuePostgresRegistrationInvite(t, writer, draft)
		use := postgresRegistrationInput(key, draft)
		submit := storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: use, RequestID: "submit-first"}
		rejectCommit := runnerCommitLoss{transactionStarter: writer.pool}
		ref, err := writer.beginRuntimeRegistrationOn(ctx, rejectCommit, submit)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		list, listErr := peer.ListRuntimeRegistrations(ctx, key, registrationFixtureOwner)
		if ref.ID != "" || listErr != nil || len(list) != 0 {
			t.Fatalf("uncommitted submission reached the inbox: %v", listErr)
		}
		assertPostgresReadbackEvents(t, peer, key, "registration_pending", 0)
		ref, err = peer.BeginRuntimeRegistration(ctx, submit)
		if err != nil || ref.ID != use.ID {
			t.Fatalf("explicit submission retry failed: %v", err)
		}
		approvePostgresRegistration(t, peer, key, ref.ID)
		claim := storage.RuntimeRegistrationClaim{Tenant: key.Tenant, ID: ref.ID, Proof: use.Proof,
			Credential: use.Credential, RequestID: "claim-first"}
		got, err := writer.claimRuntimeRegistrationOn(ctx, rejectCommit, claim)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if got != (storage.RuntimeRegistrationCredential{}) || postgresRegistrationInboxItem(t, peer, key, ref.ID).State != registrationApproved {
			t.Fatal("uncommitted claim changed the approval or returned the credential")
		}
		assertPostgresReviewFault(t, peer.CheckRuntimeProjectRead(ctx, key, claim.Credential), "UNAUTHORIZED")
		assertPostgresReadbackEvents(t, peer, key, "registration_claimed", 0)
		got, err = peer.ClaimRuntimeRegistration(ctx, claim)
		if err != nil || got.Token != use.Credential {
			t.Fatalf("explicit claim retry failed: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, key, "registration_pending", 1)
		assertPostgresReadbackEvents(t, peer, key, "registration_claimed", 1)
	})

}

func postgresRegistrationDraft(t *testing.T, s *Schema, label string, approval bool) (storage.ProjectKey, storage.RuntimeEnrollmentIssuance) {
	t.Helper()
	key := newPostgresReadbackProject(t, s, registrationFixtureTenant, registrationFixtureOwner, "registration-"+label)
	return key, storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: storage.RuntimeEnrollmentDraft{
		ProjectKey: key, OwnerCredential: registrationFixtureOwner, Scope: "write",
		Code: credentialDigest("postgres-fixture-invitation-" + label), Approval: approval,
	}, RequestID: "invite-first"}
}

func issuePostgresRegistrationInvite(t *testing.T, s *Schema, draft storage.RuntimeEnrollmentIssuance) {
	t.Helper()
	if _, err := s.CreateRuntimeEnrollmentWithReceipt(t.Context(), draft); err != nil {
		t.Fatal(err)
	}
}

func postgresRegistrationInput(key storage.ProjectKey, draft storage.RuntimeEnrollmentIssuance) storage.RuntimeEnrollmentUse {
	return storage.RuntimeEnrollmentUse{Tenant: key.Tenant, ID: key.Project + "-agent", Name: "Registration test Agent", Code: draft.Code,
		Proof: credentialDigest("postgres-fixture-proof-" + key.Project), Credential: "postgres-fixture-primary-" + key.Project}
}

func approvePostgresRegistration(t *testing.T, s *Schema, key storage.ProjectKey, id string) {
	t.Helper()
	decision := storage.RegistrationDecisionCommand{ID: id, State: registrationApproved, RequestID: "approval-first"}
	if _, err := s.DecideRuntimeRegistration(t.Context(), key, registrationFixtureOwner, decision); err != nil {
		t.Fatal(err)
	}
}

func postgresRegistrationInboxItem(t *testing.T, s *Schema, key storage.ProjectKey, id string) storage.RuntimeRegistration {
	t.Helper()
	list, err := s.ListRuntimeRegistrations(t.Context(), key, registrationFixtureOwner)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range list {
		if item.ID == id {
			return item
		}
	}
	t.Fatal("the registration was not present in the inbox")
	return storage.RuntimeRegistration{}
}

func postgresPendingRegistration(t *testing.T, s *Schema, label string) (storage.ProjectKey, storage.RuntimeRegistrationClaim) {
	t.Helper()
	key, draft := postgresRegistrationDraft(t, s, label, true)
	issuePostgresRegistrationInvite(t, s, draft)
	use := postgresRegistrationInput(key, draft)
	in := storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: use, RequestID: "submit-first"}
	if _, err := s.BeginRuntimeRegistration(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	return key, storage.RuntimeRegistrationClaim{Tenant: key.Tenant, ID: use.ID, Proof: use.Proof,
		Credential: use.Credential, RequestID: "claim-first"}
}

func rotatePostgresRegisteredPrimary(t *testing.T, s *Schema, key storage.ProjectKey, id string) storage.RuntimeCredentialRotation {
	t.Helper()
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: id, OwnerCredential: registrationFixtureOwner,
		NewCredential: "postgres-fixture-rotated-" + id, Lifetime: time.Hour, Grace: time.Minute, RequestID: "rotate-first"}
	current, err := s.RotateRuntimeAgent(t.Context(), in)
	if err != nil || current.PreviousExpiresAt == nil {
		t.Fatalf("fixture could not rotate the primary with grace: %v", err)
	}
	return current
}

func assertPostgresRegistrationTokensActive(t *testing.T, s *Schema, key storage.ProjectKey, tokens ...string) {
	t.Helper()
	for _, token := range tokens {
		if err := s.CheckRuntimeProjectRead(t.Context(), key, token); err != nil {
			t.Fatal(err)
		}
	}
}
