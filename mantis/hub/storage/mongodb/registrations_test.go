// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoRegistrationSubmissionConsumesInvitationAndReplaysWithProof(t *testing.T) {
	// given
	in := storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{
		Tenant: claimProject.Tenant, ID: "a_registration", Name: "Fixture Agent", Code: strings.Repeat("x", 32), Proof: strings.Repeat("a", 64),
	}, RequestID: "submit-1"}
	id := bson.D{{Key: "tenant", Value: in.Tenant}, {Key: "digest", Value: digestCredential(in.Code)}}
	invite := bson.M{"_id": id, "project": claimProject.Project, "scope": "write", "approval_required": true,
		"expires_at": claimTime.Add(storage.EnrollmentLifetime)}
	ok := mongoWriteAccepted()
	project := claimFenceReplies()[3]
	store, seen := mockTaskStore(t, findTasksReply("agent_enrollments", invite), project, findTasksReply(receiptCollection), ok, ok, ok, ok, ok, ok)

	// when
	ref, err := store.BeginRuntimeRegistration(t.Context(), in)

	// then
	if err != nil || ref.ID != in.ID || len(*seen) != 9 {
		t.Fatalf("approval registration did not consume the invitation: %+v (%v)", ref, err)
	}
	insert := (*seen)[4].Command
	out := handoffReceiptFromInsert[bson.M](t, (*seen)[7].Command)
	if insert.Lookup("insert").StringValue() != "agent_registrations" || (*seen)[8].CommandName != "commitTransaction" ||
		(*seen)[3].Command.Lookup("txnNumber").AsInt64() != (*seen)[7].Command.Lookup("txnNumber").AsInt64() ||
		bytes.Contains(insert, []byte(in.Proof)) || bytes.Contains((*seen)[7].Command, []byte(in.Code)) ||
		out["credential_fingerprint"] != digestCredential(in.Proof) {
		t.Fatal("invitation, pending registration and proof-bound receipt must commit together without plaintext secrets")
	}
	event := handoffReceiptFromInsert[eventDocument](t, (*seen)[6].Command)
	if event.Value.Kind != "registration_pending" || event.Value.Actor != in.ID {
		t.Fatal("the pending event did not identify the correct registration")
	}

	t.Run("original proof replays after consumption", func(t *testing.T) {
		invite["used_at"] = claimTime
		peer, replay := mockTaskStore(t, findTasksReply("agent_enrollments", invite), project, findTasksReply(receiptCollection, out), ok)
		retry := in
		retry.ID = "a_different_generated_id"
		ref, err := peer.BeginRuntimeRegistration(t.Context(), retry)
		if err != nil || ref.ID != in.ID || len(*replay) != 4 || (*replay)[3].CommandName != "commitTransaction" {
			t.Fatalf("replay did not return the original registration: %+v (%v)", ref, err)
		}
	})
	t.Run("wrong proof cannot recover the reference", func(t *testing.T) {
		peer, _ := mockTaskStore(t, findTasksReply("agent_enrollments", invite), project, findTasksReply(receiptCollection, out), ok)
		retry := in
		retry.Proof = strings.Repeat("b", 64)
		ref, err := peer.BeginRuntimeRegistration(t.Context(), retry)
		assertClaimFault(t, err, "UNAUTHORIZED")
		if ref.ID != "" {
			t.Fatal("a mismatched proof exposed a registration reference")
		}
	})
}

func TestMongoRegistrationClaimRecoversOnlyTheCurrentPrimary(t *testing.T) {
	// given
	in := storage.RuntimeRegistrationClaim{Tenant: claimProject.Tenant, ID: "a_registration", Proof: strings.Repeat("a", 64),
		Credential: strings.Repeat("t", 32), RequestID: "claim-1"}
	item := registrationFixture(in, "approved")
	ok := mongoWriteAccepted()
	project := claimFenceReplies()[3]
	initial := []bson.D{findTasksReply(registrationCollection, item), project, ok, ok, ok, ok, ok, ok, ok}
	store, seen := mockTaskStore(t, append(initial[:len(initial):len(initial)], ok)...)

	// when
	issued, err := store.ClaimRuntimeRegistration(t.Context(), in)

	// then
	if err != nil || issued.Token != in.Credential || issued.Actor.ID != in.ID || issued.Actor.Scope != "write" ||
		issued.Actor.Project != claimProject.Project || len(*seen) != 10 {
		t.Fatalf("approved registration did not activate its project identity: %+v (%v)", issued.Actor, err)
	}
	issuedDoc := handoffReceiptFromInsert[credentialDocument](t, (*seen)[4].Command)
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[8].Command)
	if receipt.CredentialFingerprint != issuedDoc.ID.Digest || receipt.Fingerprint != storage.RegistrationClaimReceiptFingerprint ||
		bytes.Contains((*seen)[8].Command, []byte(in.Credential)) || bytes.Contains((*seen)[4].Command, []byte(in.Credential)) ||
		(*seen)[4].Command.Lookup("txnNumber").AsInt64() != (*seen)[8].Command.Lookup("txnNumber").AsInt64() ||
		(*seen)[9].CommandName != "commitTransaction" {
		t.Fatal("registration must publish only the credential digest and its sealed receipt atomically")
	}

	t.Run("unknown commit does not disclose the tentative credential", func(t *testing.T) {
		unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
		rejected := append(initial[:len(initial):len(initial)], unknown, ok)
		peer, commands := mockTaskStore(t, append(rejected, findTasksReply(registrationCollection, item), ok)...)
		result, err := peer.ClaimRuntimeRegistration(t.Context(), in)
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		readback := (*commands)[len(initial)+1:]
		if len(readback) != 3 || readback[0].CommandName != "abortTransaction" ||
			readback[1].CommandName != "find" || readback[2].CommandName != "abortTransaction" {
			t.Fatal("recovery must only read the registration when no claim committed")
		}
		if result.Token != "" || result.Actor.ID != "" {
			t.Fatal("an unconfirmed claim exposed the credential or Agent")
		}
	})

	item.Value.State = "claimed"
	fences := claimFenceReplies()
	fences[0] = reflectMongoValue(bson.M{"actor": in.ID, "project": claimProject.Project, "channel": "both", "grant_epoch": int64(1)})
	fences[2] = reflectMongoValue(bson.M{"scope": "write", "credential_epoch": int64(1)})
	reads := append([]bson.D{findTasksReply(registrationCollection, item), findTasksReply(receiptCollection, receipt)}, fences[:4]...)
	retry := in
	retry.Credential = strings.Repeat("z", 32)
	t.Run("same proof and key replay the issued token", func(t *testing.T) {
		peer, commands := mockTaskStore(t, append(reads[:len(reads):len(reads)], findTasksReply(credentialCollection, issuedDoc), ok)...)
		again, err := peer.ClaimRuntimeRegistration(t.Context(), retry)
		if err != nil || again.Token != issued.Token || !again.Expires.Equal(issued.Expires) || len(*commands) != 8 ||
			(*commands)[7].CommandName != "commitTransaction" {
			t.Fatalf("same-key claim did not recover the original credential: %v", err)
		}
	})
	t.Run("still active predecessor cannot be returned after rotation", func(t *testing.T) {
		latest := issuedDoc
		latest.ID.Digest = digestCredential("rotated-fixture")
		latest.Generation++
		latest.TokenID = "replacement"
		peer, commands := mockTaskStore(t, append(reads[:len(reads):len(reads)], findTasksReply(credentialCollection, latest), ok)...)
		again, err := peer.ClaimRuntimeRegistration(t.Context(), retry)
		assertClaimFault(t, err, "CONFLICT")
		if again.Token != "" || len(*commands) != 8 || (*commands)[7].CommandName != "abortTransaction" {
			t.Fatal("rotation allowed a predecessor to be recovered from the registration receipt")
		}
	})
}

func registrationFixture(in storage.RuntimeRegistrationClaim, state string) registrationDocument {
	return registrationDocument{
		ID: registrationID{Tenant: in.Tenant, Registration: in.ID}, ProofDigest: digestCredential(in.Proof), NeedsReview: state == "pending",
		Value: storage.RuntimeRegistration{ID: in.ID, Project: claimProject.Project, Name: "Fixture Agent", Scope: "write", State: state,
			Created: claimTime.Add(-time.Minute), Expires: claimTime.Add(time.Hour), Updated: claimTime.Add(-time.Minute)},
	}
}

func TestMongoRegistrationDecisionIsReplayedWithoutAnotherTransition(t *testing.T) {
	// given
	in := storage.RegistrationDecisionCommand{ID: "a_registration", State: "approved", RequestID: "decision-1"}
	item := registrationFixture(storage.RuntimeRegistrationClaim{Tenant: claimProject.Tenant, ID: in.ID, Proof: strings.Repeat("a", 64)}, "pending")
	ok := mongoWriteAccepted()
	store, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection),
		findTasksReply(registrationCollection, item), ok, ok, ok, ok, ok)...)

	// when
	approved, err := store.DecideRuntimeRegistration(t.Context(), claimProject, "fixture-owner", in)

	// then
	if err != nil || approved.State != "approved" || approved.ID != in.ID || !approved.Updated.Equal(claimTime) || len(*seen) != 10 {
		t.Fatalf("approval did not publish the selected registration decision: %+v (%v)", approved, err)
	}
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[8].Command)
	event := handoffReceiptFromInsert[eventDocument](t, (*seen)[7].Command)
	if event.Value.Kind != "registration_approved" || (*seen)[8].Command.Lookup("txnNumber").AsInt64() != (*seen)[5].Command.Lookup("txnNumber").AsInt64() ||
		(*seen)[9].CommandName != "commitTransaction" {
		t.Fatal("decision state, event and receipt must commit atomically")
	}

	t.Run("same decision returns original response", func(t *testing.T) {
		peer, commands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, receipt), ok)...)
		replayed, err := peer.DecideRuntimeRegistration(t.Context(), claimProject, "fixture-owner", in)
		if err != nil || replayed != approved || len(*commands) != 5 || (*commands)[4].CommandName != "commitTransaction" {
			t.Fatalf("repeated decision changed the inbox: %+v (%v)", replayed, err)
		}
	})
	t.Run("same key cannot reverse the decision", func(t *testing.T) {
		changed := in
		changed.State = "rejected"
		peer, commands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, receipt), ok)...)
		_, err := peer.DecideRuntimeRegistration(t.Context(), claimProject, "fixture-owner", changed)
		assertClaimFault(t, err, "CONFLICT")
		if len(*commands) != 5 || (*commands)[4].CommandName != "abortTransaction" {
			t.Fatal("an altered input reached a decision transition")
		}
	})
}

func TestMongoRegistrationExpiryCommitsBoundedProjectBatch(t *testing.T) {
	// given
	claim := storage.RuntimeRegistrationClaim{Tenant: claimProject.Tenant, ID: "a_registration", Proof: strings.Repeat("a", 64)}
	first := registrationFixture(claim, "pending")
	first.Value.Expires = claimTime.Add(-time.Second)
	claim.ID = "a_other"
	second := registrationFixture(claim, "approved")
	second.Value.Expires = claimTime
	project := claimFenceReplies()[3]
	changed := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 2}, {Key: "nModified", Value: 2}}
	ok := mongoWriteAccepted()
	store, seen := mockTaskStore(t, findTasksReply(registrationCollection, first), project,
		findTasksReply(registrationCollection, first, second), changed, ok, changed, ok)

	// when
	count, err := store.ExpireRuntimeRegistrations(t.Context(), claimProject.Tenant)

	// then
	if err != nil || count != 2 || len(*seen) != 7 {
		t.Fatalf("did not expire the two ready applications: %d (%v)", count, err)
	}
	query := (*seen)[2].Command
	if query.Lookup("limit").AsInt64() != storage.RegistrationPageSize ||
		query.Lookup("filter", "value.project").StringValue() != claimProject.Project ||
		(*seen)[6].CommandName != "commitTransaction" {
		t.Fatal("expiry must be bounded to one project's eligible rows")
	}
	events, err := (*seen)[5].Command.Lookup("documents").Array().Values()
	if err != nil || len(events) != 2 {
		t.Fatal("expiry did not emit an ordered event for each registration")
	}
	for i, item := range []registrationDocument{first, second} {
		var row eventDocument
		if err := bson.Unmarshal(events[i].Document(), &row); err != nil {
			t.Fatal(err)
		}
		if row.Value.Kind != "registration_expired" || row.Value.Actor != item.ID.Registration ||
			row.ID.Scope != keyForProject(claimProject) || row.Value.Cursor != int64(8+i) {
			t.Fatal("expiry emitted an incorrect project event")
		}
	}

	t.Run("the scan rechecks candidates under the project fence", func(t *testing.T) {
		peer, commands := mockTaskStore(t, findTasksReply(registrationCollection, first), project, findTasksReply(registrationCollection), ok)
		count, err := peer.ExpireRuntimeRegistrations(t.Context(), claimProject.Tenant)
		if err != nil || count != 0 || len(*commands) != 4 || (*commands)[3].CommandName != "commitTransaction" {
			t.Fatalf("stale expiry discovery overwrote a finished registration: %d (%v)", count, err)
		}
	})
}

func TestMongoEnrollmentKeepsDirectAndApprovalInvitationsSeparate(t *testing.T) {
	const mode = false
	owner := "fixture-owner"
	code := strings.Repeat("e", 32)
	invite := storage.RuntimeEnrollmentDraft{ProjectKey: claimProject, OwnerCredential: owner, Scope: "read", Code: code, Approval: mode}
	ok := mongoWriteAccepted()
	store, seen := mockTaskStore(t, append(ownerReviewFence(), ok, ok)...)
	expires, err := store.CreateRuntimeEnrollment(t.Context(), invite)
	if err != nil || !expires.Equal(claimTime.Add(storage.EnrollmentLifetime)) || len(*seen) != 5 {
		t.Fatalf("direct invitation was not created with the primary clock: %v (%v)", expires, err)
	}
	row := handoffReceiptFromInsert[enrollmentDocument](t, (*seen)[3].Command)
	if row.ID.Digest != digestCredential(code) || row.Project != claimProject.Project || row.Approval ||
		bytes.Contains((*seen)[3].Command, []byte(code)) {
		t.Fatal("stored invitation did not preserve its flow, digest and project")
	}

	in := storage.RuntimeEnrollmentUse{Tenant: claimProject.Tenant, ID: "a_direct", Name: "Direct Agent",
		Code: code, Credential: strings.Repeat("s", 32)}
	project := claimFenceReplies()[3]
	peer, commands := mockTaskStore(t, findTasksReply(enrollmentCollection, row), project, ok, ok, ok, ok, ok)
	actor, end, err := peer.EnrollRuntimeAgent(t.Context(), in)
	if err != nil || actor.ID != in.ID || actor.Scope != "read" || !end.Equal(claimTime.Add(storage.AgentCredentialLifetime)) ||
		len(*commands) != 7 || (*commands)[6].CommandName != "commitTransaction" ||
		(*commands)[2].Command.Lookup("txnNumber").AsInt64() != (*commands)[5].Command.Lookup("txnNumber").AsInt64() {
		t.Fatalf("direct enrollment did not atomically consume its invitation and issue a credential: %+v (%v)", actor, err)
	}
	peer, commands = mockTaskStore(t, findTasksReply(enrollmentCollection), ok)
	_, _, err = peer.EnrollRuntimeAgent(t.Context(), in)
	assertClaimFault(t, err, "UNAUTHORIZED")
	if len(*commands) != 2 || (*commands)[0].Command.Lookup("filter", "approval_required").Boolean() ||
		(*commands)[1].CommandName != "abortTransaction" {
		t.Fatal("direct enrollment did not bind the invitation lookup to direct mode")
	}
}

func TestMongoRegistrationInboxReturnsPendingFirstOnlyForOwner(t *testing.T) {
	in := storage.RuntimeRegistrationClaim{Tenant: claimProject.Tenant, ID: "a_review", Proof: strings.Repeat("a", 64)}
	pending := registrationFixture(in, "pending")
	in.ID = "a_decided"
	decided := registrationFixture(in, "approved")
	project := findTasksReply(projectCollection, projectState{ID: keyForProject(claimProject)})
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, append(ownerReviewFence()[:2:2], project,
		findTasksReply(registrationCollection, pending), findTasksReply(registrationCollection, decided), ok)...)
	inbox, err := store.ListRuntimeRegistrations(t.Context(), claimProject, "fixture-owner")
	if err != nil || len(inbox) != 2 || inbox[0] != pending.Value || inbox[1] != decided.Value || len(*commands) != 6 ||
		(*commands)[4].Command.Lookup("limit").AsInt64() != storage.RegistrationPageSize-1 {
		t.Fatalf("Owner's pending-first inbox was not bounded: %+v (%v)", inbox, err)
	}

	peer, commands := mockTaskStore(t, append(claimFenceReplies()[:3:3], project, ok)...)
	inbox, err = peer.ListRuntimeRegistrations(t.Context(), claimProject, "fixture-worker")
	assertClaimFault(t, err, "FORBIDDEN")
	if len(inbox) != 0 || len(*commands) != 5 || (*commands)[4].CommandName != "abortTransaction" {
		t.Fatal("non-Owner entered the inbox listing path")
	}
}
