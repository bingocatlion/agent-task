//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesRegistrationCommandsAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	home, neighbour := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	before := liveProjectCursor(t, peer, home)
	advance := func(label string) func() error {
		return func() error {
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(neighbour, testOwnerBearer, label)); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
	}

	application := testScyllaRegistration(t, writer, home, "faulted-registration")
	faults.failBefore = context.DeadlineExceeded
	_, err := writer.BeginRuntimeRegistration(ctx, application)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if inbox, err := peer.ListRuntimeRegistrations(ctx, home, testOwnerBearer); err != nil || len(inbox) != 0 {
		t.Fatalf("prepublication failure altered the registration inbox: %v", err)
	}
	faults.interruptResult = advance("after-registration-submission")
	submitted := requireRuntimeCommandReceipt(t, writer, peer, "registration submission", func(s *TenantStore) (storage.RegistrationReference, error) {
		return s.BeginRuntimeRegistration(ctx, application)
	})
	if submitted.ID != application.ID {
		t.Fatal("submission did not recover the original reservation")
	}
	wrong := application
	wrong.Proof = strings.Repeat("c4", 32)
	_, err = peer.BeginRuntimeRegistration(ctx, wrong)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	wrong = application
	wrong.Name += " changed"
	_, err = peer.BeginRuntimeRegistration(ctx, wrong)
	assertRuntimeFault(t, err, "CONFLICT")

	decision := storage.RegistrationDecisionCommand{ID: submitted.ID, State: registrationApproved, RequestID: "decide-after-disconnect"}
	faults.interruptResult = advance("after-registration-decision")
	approved := requireRuntimeCommandReceipt(t, writer, peer, "registration approval", func(s *TenantStore) (storage.RuntimeRegistration, error) {
		return s.DecideRuntimeRegistration(ctx, home, testOwnerBearer, decision)
	})
	if approved.State != registrationApproved || approved.ID != submitted.ID {
		t.Fatal("approval did not recover the original decision")
	}
	changed := decision
	changed.State = registrationRejected
	_, err = peer.DecideRuntimeRegistration(ctx, home, testOwnerBearer, changed)
	assertRuntimeFault(t, err, "CONFLICT")

	claim := storage.RuntimeRegistrationClaim{Tenant: home.Tenant, ID: submitted.ID, Proof: application.Proof,
		Credential: "fixture-approval-original-bearer", RequestID: "claim-after-disconnect"}
	faults.failBefore = context.DeadlineExceeded
	unpublished, err := writer.ClaimRuntimeRegistration(ctx, claim)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if unpublished.Token != "" || liveProjectCursor(t, peer, home) != before+2 {
		t.Fatal("prepublication failure issued a token or changed the project cursor")
	}
	faults.interruptResult = advance("after-registration-claim")
	claimed := requireRuntimeCommandReceipt(t, writer, peer, "registration claim", func(s *TenantStore) (storage.RuntimeRegistrationCredential, error) {
		return s.ClaimRuntimeRegistration(ctx, claim)
	})
	if claimed.Token != claim.Credential || claimed.Actor.ID != submitted.ID {
		t.Fatal("claim did not recover the original primary credential")
	}
	if older, err := peer.DecideRuntimeRegistration(ctx, home, testOwnerBearer, decision); err != nil || !reflect.DeepEqual(older, approved) {
		t.Fatalf("claim changed the historical approval receipt: %v", err)
	}
	if _, err := peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: home.Tenant, AgentID: submitted.ID,
		OwnerCredential: testOwnerBearer, NewCredential: "fixture-approval-replacement-bearer", Lifetime: time.Hour}); err != nil {
		t.Fatal(err)
	}
	retired, err := writer.ClaimRuntimeRegistration(ctx, claim)
	assertRuntimeFault(t, err, "CONFLICT")
	if retired.Token != "" {
		t.Fatal("approval replay returned a superseded primary credential")
	}

	direct := newScyllaDirectRegistration(t, writer, home, "faulted-direct")
	faults.interruptResult = advance("after-direct-enrollment")
	enrolled := requireRuntimeCommandReceipt(t, writer, peer, "direct enrollment", func(s *TenantStore) (storage.RuntimeRegistrationCredential, error) {
		return s.EnrollRuntimeAgentWithReceipt(ctx, direct)
	})
	retry := direct
	retry.ID, retry.Credential = "unused-direct-identity", "fixture-unused-direct-bearer"
	if original, err := peer.EnrollRuntimeAgentWithReceipt(ctx, retry); err != nil || !reflect.DeepEqual(original, enrolled) {
		t.Fatalf("direct enrollment replay did not recover the original issued credential: %v", err)
	}
	retry.Proof = strings.Repeat("c4", 32)
	denied, err := peer.EnrollRuntimeAgentWithReceipt(ctx, retry)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	if denied.Token != "" {
		t.Fatal("direct enrollment disclosed a credential for a different proof")
	}

	cancelled := newScyllaDirectRegistration(t, writer, home, "cancelled-direct")
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	faults.interruptResult = func() error {
		cancel()
		return context.DeadlineExceeded
	}
	unknown, err := writer.EnrollRuntimeAgentWithReceipt(requestCtx, cancelled)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if unknown.Token != "" {
		t.Fatal("cancelled request disclosed a credential with an uncertain result")
	}
	if original, err := peer.EnrollRuntimeAgentWithReceipt(ctx, cancelled); err != nil || original.Token != cancelled.Credential {
		t.Fatalf("peer could not recover the original enrollment after cancellation: %v", err)
	}

	page, err := peer.ReadRuntimeProjectEvents(ctx, home, testOwnerBearer, before, true)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, event := range page.Items {
		kinds = append(kinds, event.Kind)
	}
	want := []string{"registration_pending", "registration_approved", "registration_claimed", "agent_credential_rotated", "agent_enrolled", "agent_enrolled"}
	if !reflect.DeepEqual(kinds, want) || page.Next != before+int64(len(want)) {
		t.Fatalf("onboarding reconciliation changed the project event stream: %v", kinds)
	}
	t.Log("Four onboarding commands reconciled after head advancement; proof, cancellation, superseded bearer and six unique events verified")
}

// newScyllaDirectRegistration prepares a distinct one-time invitation and original proof for the isolated fixture.
func newScyllaDirectRegistration(t *testing.T, store *TenantStore, key storage.ProjectKey, id string) storage.RuntimeDirectEnrollment {
	t.Helper()
	invite := storage.RuntimeEnrollmentDraft{ProjectKey: key, OwnerCredential: testOwnerBearer, Scope: "write",
		Code: "fixture-direct-enrollment-invitation-" + id}
	if _, err := store.CreateRuntimeEnrollment(t.Context(), invite); err != nil {
		t.Fatal(err)
	}
	return storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{Tenant: key.Tenant, ID: id,
		Name: "Fixture workstation", Code: invite.Code, Proof: strings.Repeat("ab", 32), Credential: "fixture-registration-bearer-" + id},
		RequestID: "enroll-" + id}
}
