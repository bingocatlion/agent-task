// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"context"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyMongoRegistrationReadback(t *testing.T, writer, peer *Store) {
	t.Run("issuance recovers the unused invitation", func(t *testing.T) {
		ctx := t.Context()
		key, draft := mongoRegistrationDraft(t, writer, "issue", false)
		before := mongoPlanControlCursor(t, peer, key)
		issued := recoverMongoWorkerResult(t, writer, peer, "invitation issuance", func(s *Store) (storage.RuntimeIssuedEnrollment, error) {
			return s.CreateRuntimeEnrollmentWithReceipt(ctx, draft)
		}, func(_ storage.RuntimeIssuedEnrollment) {
			next := draft
			next.RequestID, next.Code = "issue-next", digestCredential("second-issued-invitation")
			mongoIssueRegistrationInvite(t, peer, next)
		})
		verifyMongoRegistrationReceiptWhileLocked(t, writer, keyForProject(key), issued, "CONFLICT",
			func(ctx context.Context, changed bool) (storage.RuntimeIssuedEnrollment, error) {
				replay := draft
				if changed {
					replay.Approval = !replay.Approval
				}
				return peer.CreateRuntimeEnrollmentWithReceipt(ctx, replay)
			})
		if issued.Code != draft.Code || issued.Expires.IsZero() {
			t.Fatal("the original invitation was not restored")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("issuance withholds a consumed invitation", func(t *testing.T) {
		ctx := t.Context()
		key, draft := mongoRegistrationDraft(t, writer, "issue-consumed", false)
		use := mongoRegistrationInput(key, draft)
		before := mongoPlanControlCursor(t, peer, key)
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			if _, err := peer.EnrollRuntimeAgentWithReceipt(ctx, storage.RuntimeDirectEnrollment{
				RuntimeEnrollmentUse: use, RequestID: "consume-while-issuing",
			}); err != nil {
				t.Fatal(err)
			}
		})
		defer stop()
		got, err := monitored.CreateRuntimeEnrollmentWithReceipt(ctx, draft)
		assertClaimFault(t, err, "CONFLICT")
		checkMongoRegistrationWhileLocked(t, writer, keyForProject(key), func(ctx context.Context) {
			refused, err := peer.CreateRuntimeEnrollmentWithReceipt(ctx, draft)
			assertClaimFault(t, err, "CONFLICT")
			if refused.Code != "" {
				t.Fatal("locked replay exposed a consumed invitation")
			}
		})
		if got.Code != "" {
			t.Fatal("issuance returned a consumed invitation")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("direct enrollment restores the original credential", func(t *testing.T) {
		ctx := t.Context()
		key, draft := mongoRegistrationDraft(t, writer, "direct", false)
		mongoIssueRegistrationInvite(t, writer, draft)
		in := storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: mongoRegistrationInput(key, draft), RequestID: "direct-first"}
		before := mongoPlanControlCursor(t, peer, key)
		got := recoverMongoWorkerResult(t, writer, peer, "direct enrollment", func(s *Store) (storage.RuntimeRegistrationCredential, error) {
			return s.EnrollRuntimeAgentWithReceipt(ctx, in)
		}, func(_ storage.RuntimeRegistrationCredential) {})
		verifyMongoRegistrationReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), got, "UNAUTHORIZED",
			func(ctx context.Context, changed bool) (storage.RuntimeRegistrationCredential, error) {
				replay := in
				if changed {
					replay.Proof = digestCredential("wrong-direct-enrollment-proof")
				}
				return peer.EnrollRuntimeAgentWithReceipt(ctx, replay)
			})
		if got.Actor.ID != in.ID || got.Token != in.Credential {
			t.Fatal("enrollment failed to recover the original identity")
		}
		other := in
		other.Proof = digestCredential("wrong-proof")
		_, err := peer.EnrollRuntimeAgentWithReceipt(ctx, other)
		assertClaimFault(t, err, "UNAUTHORIZED")
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
	})
	t.Run("direct enrollment withholds a superseded primary", func(t *testing.T) {
		ctx := t.Context()
		key, draft := mongoRegistrationDraft(t, writer, "direct-rotated", false)
		mongoIssueRegistrationInvite(t, writer, draft)
		in := storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: mongoRegistrationInput(key, draft), RequestID: "direct-first"}
		before := mongoPlanControlCursor(t, peer, key)
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			mongoRotateRegisteredAgent(t, peer, key, in.ID)
		})
		defer stop()
		got, err := monitored.EnrollRuntimeAgentWithReceipt(ctx, in)
		assertClaimFault(t, err, "UNAUTHORIZED")
		checkMongoRegistrationWhileLocked(t, writer, tenantWriteScope(key.Tenant), func(ctx context.Context) {
			refused, err := peer.EnrollRuntimeAgentWithReceipt(ctx, in)
			assertClaimFault(t, err, "UNAUTHORIZED")
			if refused.Token != "" {
				t.Fatal("locked replay returned an outdated direct enrollment credential")
			}
		})
		if got.Token != "" {
			t.Fatal("direct enrollment returned an outdated credential")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("submission recovers its reference after approval", func(t *testing.T) {
		ctx := t.Context()
		key, draft := mongoRegistrationDraft(t, writer, "submit", true)
		mongoIssueRegistrationInvite(t, writer, draft)
		in := storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: mongoRegistrationInput(key, draft), RequestID: "submit-first"}
		before := mongoPlanControlCursor(t, peer, key)
		ref := recoverMongoWorkerResult(t, writer, peer, "registration submission", func(s *Store) (storage.RegistrationReference, error) {
			return s.BeginRuntimeRegistration(ctx, in)
		}, func(prior storage.RegistrationReference) {
			mongoApproveRegistration(t, peer, key, prior.ID)
		})
		verifyMongoRegistrationReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), ref, "CONFLICT",
			func(ctx context.Context, changed bool) (storage.RegistrationReference, error) {
				replay := in
				if changed {
					replay.Name = "Different registrant"
				}
				return peer.BeginRuntimeRegistration(ctx, replay)
			})
		if ref.ID != in.ID {
			t.Fatal("submission failed to restore the original reference")
		}
		item := mongoRegistrationInboxItem(t, peer, key, ref.ID)
		if item.State != registrationApproved {
			t.Fatal("recovering the submission changed the later approval")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("approval recovers the original decision after claim", func(t *testing.T) {
		ctx := t.Context()
		key, claim := mongoPendingRegistration(t, writer, "decision")
		in := storage.RegistrationDecisionCommand{ID: claim.ID, State: registrationApproved, RequestID: "decision-first"}
		before := mongoPlanControlCursor(t, peer, key)
		approved := recoverMongoWorkerResult(t, writer, peer, "registration approval", func(s *Store) (storage.RuntimeRegistration, error) {
			return s.DecideRuntimeRegistration(ctx, key, reconciliationOwner, in)
		}, func(_ storage.RuntimeRegistration) {
			if _, err := peer.ClaimRuntimeRegistration(ctx, claim); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoRegistrationReceiptWhileLocked(t, writer, keyForProject(key), approved, "CONFLICT",
			func(ctx context.Context, changed bool) (storage.RuntimeRegistration, error) {
				replay := in
				if changed {
					replay.State = registrationRejected
				}
				return peer.DecideRuntimeRegistration(ctx, key, reconciliationOwner, replay)
			})
		item := mongoRegistrationInboxItem(t, peer, key, claim.ID)
		if approved.State != registrationApproved || item.State != registrationClaimed {
			t.Fatal("decision recovery changed the later claim")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("claim recovers its original active primary", func(t *testing.T) {
		key, in := mongoPendingRegistration(t, writer, "claim")
		mongoApproveRegistration(t, writer, key, in.ID)
		before := mongoPlanControlCursor(t, peer, key)
		claimed := recoverMongoWorkerResult(t, writer, peer, "registration claim", func(s *Store) (storage.RuntimeRegistrationCredential, error) {
			return s.ClaimRuntimeRegistration(t.Context(), in)
		}, func(_ storage.RuntimeRegistrationCredential) {})
		verifyMongoRegistrationReceiptWhileLocked(t, writer, tenantWriteScope(key.Tenant), claimed, "UNAUTHORIZED",
			func(ctx context.Context, changed bool) (storage.RuntimeRegistrationCredential, error) {
				replay := in
				if changed {
					replay.Proof = digestCredential("wrong-registration-claim-proof")
				}
				return peer.ClaimRuntimeRegistration(ctx, replay)
			})
		if claimed.Token != in.Credential || claimed.Actor.ID != in.ID {
			t.Fatal("claim did not restore the original identity")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 1)
	})
	t.Run("claim withholds a superseded primary", func(t *testing.T) {
		key, in := mongoPendingRegistration(t, writer, "claim-rotated")
		mongoApproveRegistration(t, writer, key, in.ID)
		before := mongoPlanControlCursor(t, peer, key)
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			mongoRotateRegisteredAgent(t, peer, key, in.ID)
		})
		defer stop()
		got, err := monitored.ClaimRuntimeRegistration(t.Context(), in)
		assertClaimFault(t, err, "CONFLICT")
		checkMongoRegistrationWhileLocked(t, writer, tenantWriteScope(key.Tenant), func(ctx context.Context) {
			refused, err := peer.ClaimRuntimeRegistration(ctx, in)
			assertClaimFault(t, err, "CONFLICT")
			if refused.Token != "" {
				t.Fatal("locked replay returned an outdated registration credential")
			}
		})
		if got.Token != "" {
			t.Fatal("claim returned an outdated credential")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("rejected submission and claim commits require explicit retry", func(t *testing.T) {
		ctx := t.Context()
		key, draft := mongoRegistrationDraft(t, writer, "uncommitted", true)
		mongoIssueRegistrationInvite(t, writer, draft)
		use := mongoRegistrationInput(key, draft)
		in := storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: use, RequestID: "submit-first"}
		before := mongoPlanControlCursor(t, peer, key)
		stop := rejectPlanControlCommit(t, writer)
		out, err := writer.BeginRuntimeRegistration(ctx, in)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if out.ID != "" {
			t.Fatal("uncommitted submission returned a reference")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 0)

		ref, err := peer.BeginRuntimeRegistration(ctx, in)
		if err != nil || ref.ID != in.ID {
			t.Fatalf("explicit retry did not consume the original invitation: %v", err)
		}
		mongoApproveRegistration(t, peer, key, in.ID)
		claim := storage.RuntimeRegistrationClaim{Tenant: key.Tenant, ID: in.ID, Proof: use.Proof, Credential: use.Credential, RequestID: "claim-first"}
		stop = rejectPlanControlCommit(t, writer)
		claimed, err := writer.ClaimRuntimeRegistration(ctx, claim)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if claimed.Token != "" {
			t.Fatal("uncommitted claim returned a credential")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
		claimed, err = peer.ClaimRuntimeRegistration(ctx, claim)
		if err != nil || claimed.Token != claim.Credential {
			t.Fatalf("explicit retry did not activate the original registration: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 3)
	})
}

func checkMongoRegistrationWhileLocked(t *testing.T, writer *Store, scope projectID, check func(context.Context)) {
	t.Helper()
	defer lockMongoReceiptMutation(t, writer, func(ctx context.Context) error {
		return writer.admitTenantWrite(ctx, tenantWriteLane(scope))
	})()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	check(ctx)
}

func verifyMongoRegistrationReceiptWhileLocked[T any](t *testing.T, writer *Store, scope projectID, original T, faultCode string,
	replay func(context.Context, bool) (T, error),
) {
	t.Helper()
	checkMongoRegistrationWhileLocked(t, writer, scope, func(ctx context.Context) {
		prior, err := replay(ctx, false)
		if err != nil || !reflect.DeepEqual(prior, original) {
			t.Fatalf("admission lock prevented replay of the original registration receipt: %v", err)
		}
		_, err = replay(ctx, true)
		assertClaimFault(t, err, faultCode)
	})
}

func mongoRegistrationDraft(t *testing.T, store *Store, label string, approval bool) (storage.ProjectKey, storage.RuntimeEnrollmentIssuance) {
	t.Helper()
	key := reconciliationProject(t, store, "registration-"+label)
	return key, storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: storage.RuntimeEnrollmentDraft{
		ProjectKey: key, OwnerCredential: reconciliationOwner, Scope: "write", Code: digestCredential("fixture-invitation-" + label), Approval: approval,
	}, RequestID: "issue-first"}
}

func mongoRegistrationInput(key storage.ProjectKey, draft storage.RuntimeEnrollmentIssuance) storage.RuntimeEnrollmentUse {
	return storage.RuntimeEnrollmentUse{Tenant: key.Tenant, ID: key.Project + "-agent", Name: "Registration tester", Code: draft.Code,
		Proof: digestCredential("fixture-proof-" + key.Project), Credential: "fixture-primary-" + key.Project}
}

func mongoIssueRegistrationInvite(t *testing.T, store *Store, draft storage.RuntimeEnrollmentIssuance) {
	t.Helper()
	if _, err := store.CreateRuntimeEnrollmentWithReceipt(t.Context(), draft); err != nil {
		t.Fatal(err)
	}
}

func mongoPendingRegistration(t *testing.T, store *Store, label string) (storage.ProjectKey, storage.RuntimeRegistrationClaim) {
	t.Helper()
	key, draft := mongoRegistrationDraft(t, store, label, true)
	mongoIssueRegistrationInvite(t, store, draft)
	use := mongoRegistrationInput(key, draft)
	_, err := store.BeginRuntimeRegistration(t.Context(), storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: use, RequestID: "submit-first"})
	if err != nil {
		t.Fatal(err)
	}
	return key, storage.RuntimeRegistrationClaim{Tenant: key.Tenant, ID: use.ID, Proof: use.Proof, Credential: use.Credential, RequestID: "claim-first"}
}

func mongoApproveRegistration(t *testing.T, store *Store, key storage.ProjectKey, id string) {
	t.Helper()
	in := storage.RegistrationDecisionCommand{ID: id, State: registrationApproved, RequestID: "approve-first"}
	if _, err := store.DecideRuntimeRegistration(t.Context(), key, reconciliationOwner, in); err != nil {
		t.Fatal(err)
	}
}

func mongoRotateRegisteredAgent(t *testing.T, store *Store, key storage.ProjectKey, id string) {
	t.Helper()
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: id,
		OwnerCredential: reconciliationOwner, NewCredential: "fixture-rotated-" + id, Lifetime: time.Hour, Grace: time.Minute, RequestID: "rotate-first"}
	if _, err := store.RotateRuntimeAgent(t.Context(), in); err != nil {
		t.Fatal(err)
	}
}

func mongoRegistrationInboxItem(t *testing.T, store *Store, key storage.ProjectKey, id string) storage.RuntimeRegistration {
	t.Helper()
	list, err := store.ListRuntimeRegistrations(t.Context(), key, reconciliationOwner)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range list {
		if item.ID == id {
			return item
		}
	}
	t.Fatal("registration not present in the inbox")
	return storage.RuntimeRegistration{}
}
