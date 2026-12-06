// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"strings"
	"testing"
)

func TestSQLitePublicRegistrationReconcilesCommittedCommands(t *testing.T) {
	proof := strings.Repeat("ab", 32)
	t.Run("direct enrollment", func(t *testing.T) {
		ctx := t.Context()
		writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
		if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
			t.Fatal(err)
		}
		invite, err := writer.CreateEnrollment(ctx, owner, AgentInput{Project: "demo"})
		if err != nil {
			t.Fatal(err)
		}
		input := EnrollInput{Code: invite.Code, Name: "Worker", Proof: proof, RequestID: "direct-enroll"}
		issued, err := fail(func() {}).Enroll(ctx, input)
		if err != nil || issued.Token == "" || issued.ID == "" {
			t.Fatalf("expected the committed enrollment credential: %v", err)
		}
		replay, err := peer.Enroll(ctx, input)
		if err != nil || replay.Token != issued.Token || replay.ID != issued.ID || !replay.Expires.Equal(issued.Expires) {
			t.Fatalf("explicit enrollment replay returned a different result: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "agent_enrolled", 1)
	})

	t.Run("approval application", func(t *testing.T) {
		ctx := t.Context()
		writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
		if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
			t.Fatal(err)
		}
		invite, err := writer.CreateApprovalEnrollment(ctx, owner, AgentInput{Project: "demo"})
		if err != nil {
			t.Fatal(err)
		}
		input := BeginRegistrationInput{
			EnrollInput: EnrollInput{Code: invite.Code, Name: "Worker"},
			Proof:       proof,
			RequestID:   "submit-application",
		}
		ref, err := fail(func() {}).BeginRegistration(ctx, input)
		if err != nil || ref.ID == "" {
			t.Fatalf("expected the committed registration reference: %v", err)
		}
		replay, err := peer.BeginRegistration(ctx, input)
		if err != nil || replay != ref {
			t.Fatalf("explicit application replay returned a different reference: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "registration_pending", 1)
	})

	t.Run("approved claim", func(t *testing.T) {
		ctx := t.Context()
		live, owner, _, inject := credentialCommitFixture(t)
		input := prepareSQLiteRegistrationClaim(t, live, owner, proof)
		issued, err := inject(true, func() {}).ClaimRegistration(ctx, input)
		if err != nil || issued.Token == "" || issued.ID != input.ID {
			t.Fatalf("expected the original approved credential: %v", err)
		}
		replay, err := live.ClaimRegistration(ctx, input)
		if err != nil || replay.Token != issued.Token || replay.ID != issued.ID || !replay.Expires.Equal(issued.Expires) {
			t.Fatalf("explicit claim replay returned a different credential: %v", err)
		}
		countOwnerProvisioningEvents(t, live, "registration_claimed", 1)
	})

	t.Run("approved claim rolled back", func(t *testing.T) {
		ctx := t.Context()
		live, owner, _, inject := credentialCommitFixture(t)
		input := prepareSQLiteRegistrationClaim(t, live, owner, proof)
		issued, err := inject(false, func() {}).ClaimRegistration(ctx, input)
		if PublicFault(err).Code != "COMMIT_UNKNOWN" || issued.Token != "" {
			t.Fatalf("missing claim receipt should leave the commit unknown: %v", err)
		}
		items, err := live.ListRegistrations(ctx, owner, "demo")
		if err != nil || len(items) != 1 || items[0].State != registrationApproved {
			t.Fatalf("readback changed the approved registration: %v", err)
		}
		countOwnerProvisioningEvents(t, live, "registration_claimed", 0)
	})

	t.Run("credential rotated before claim readback", func(t *testing.T) {
		ctx := t.Context()
		live, owner, _, inject := credentialCommitFixture(t)
		input := prepareSQLiteRegistrationClaim(t, live, owner, proof)
		broken := inject(true, func() {
			if _, err := live.RotateCredentials(ctx, owner, input.ID, RotateCredentialInput{GraceSeconds: 60}); err != nil {
				t.Fatalf("could not rotate the credential before readback: %v", err)
			}
		})
		issued, err := broken.ClaimRegistration(ctx, input)
		if PublicFault(err).Code != "CONFLICT" || issued.Token != "" {
			t.Fatalf("readback disclosed a superseded credential or lost the conflict: %v", err)
		}
		countOwnerProvisioningEvents(t, live, "registration_claimed", 1)
	})
}

func prepareSQLiteRegistrationClaim(t *testing.T, live *Store, owner Actor, proof string) ClaimRegistrationInput {
	t.Helper()
	ctx := t.Context()
	invite, err := live.CreateApprovalEnrollment(ctx, owner, AgentInput{Project: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := live.BeginRegistration(ctx, BeginRegistrationInput{
		EnrollInput: EnrollInput{Code: invite.Code, Name: "Worker"},
		Proof:       proof,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.DecideRegistration(ctx, owner, "demo", ref.ID, RegistrationDecision{Decision: "approve"}); err != nil {
		t.Fatal(err)
	}
	return ClaimRegistrationInput{RegistrationReference: ref, Proof: proof, RequestID: "claim-approved"}
}
