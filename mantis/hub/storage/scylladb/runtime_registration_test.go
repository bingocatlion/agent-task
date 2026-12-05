// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaApprovalPublishesClaimAndRecoversUnknownCAS(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	submission := testScyllaRegistration(t, writer, key, "cas-workstation")
	db.failBeforeCAS = true
	_, err := writer.BeginRuntimeRegistration(ctx, submission)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if inbox, err := peer.ListRuntimeRegistrations(ctx, key, testOwnerBearer); err != nil || len(inbox) != 0 {
		t.Fatalf("prepublication failure created an entry in the inbox: %v", err)
	}
	db.loseCASReply = true
	committed, err := writer.BeginRuntimeRegistration(ctx, submission)
	if err != nil || committed.ID != submission.ID {
		t.Fatalf("submission did not recover the committed reference: %v", err)
	}
	retry := submission
	retry.ID = "retry-reservation"
	ref, err := peer.BeginRuntimeRegistration(ctx, retry)
	if err != nil || ref != committed {
		t.Fatalf("peer did not recover the submitted registration: %v", err)
	}
	decision := storage.RegistrationDecisionCommand{ID: ref.ID, State: registrationApproved, RequestID: "approve-workstation"}
	db.loseCASReply = true
	decided, err := writer.DecideRuntimeRegistration(ctx, key, testOwnerBearer, decision)
	if err != nil || decided.State != registrationApproved {
		t.Fatalf("decision did not recover the committed approval: %v", err)
	}
	approved, err := peer.DecideRuntimeRegistration(ctx, key, testOwnerBearer, decision)
	if err != nil || approved.ID != decided.ID || approved.State != decided.State || !approved.Updated.Equal(decided.Updated) {
		t.Fatalf("peer did not recover the approved decision: %v", err)
	}
	in := storage.RuntimeRegistrationClaim{Tenant: key.Tenant, ID: ref.ID, Proof: submission.Proof,
		Credential: "fixture-original-registration-primary", RequestID: "claim-workstation"}
	receipt := storage.RegistrationClaimReceiptKey(key.Project, in.ID, in.RequestID)
	db.beforeCAS = func() {
		db.beforeCAS = nil
		view, err := peer.Read(ctx, key.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		row, found, err := readRegistration(ctx, view, in.ID)
		if err != nil || !found || row.State != registrationApproved {
			t.Fatalf("claim became visible before publication: %v", err)
		}
		for _, node := range []string{"agent/" + in.ID, credentialKey(in.Credential), credentialReceiptKey(receipt), eventKey(key.Project, 3)} {
			if _, found, err := view.Get(ctx, node); found || err != nil {
				t.Fatalf("claim state escaped before publication: %v", err)
			}
		}
	}
	db.loseCASReply = true
	claimed, err := writer.ClaimRuntimeRegistration(ctx, in)
	if err != nil || claimed.Token != in.Credential || claimed.Actor.ID != ref.ID {
		t.Fatalf("claim did not recover the committed credential: %v", err)
	}
	in.Credential = "fixture-replacement-on-claim-replay"
	got, err := peer.ClaimRuntimeRegistration(ctx, in)
	if err != nil || got.Actor != claimed.Actor || got.Token != claimed.Token || !got.Expires.Equal(claimed.Expires) {
		t.Fatalf("peer did not recover the original credential: %v", err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 3 {
		t.Fatalf("expected three registration events: %v", err)
	}
	for i, state := range []string{registrationPending, registrationApproved, registrationClaimed} {
		if event := page.Items[i]; event.Actor != ref.ID || event.Kind != "registration_"+state || event.Status != state {
			t.Fatalf("state %s was not published exactly once in order", state)
		}
	}
}

func TestScyllaRegistrationExpiryClosesOnlyUnclaimedApplications(t *testing.T) {
	db, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	waiting := testScyllaRegistration(t, store, key, "pending-workstation")
	accepted := testScyllaRegistration(t, store, key, "accepted-workstation")
	rejected := testScyllaRegistration(t, store, key, "rejected-workstation")
	for _, submission := range []storage.RuntimeRegistrationSubmission{waiting, accepted, rejected} {
		if _, err := store.BeginRuntimeRegistration(ctx, submission); err != nil {
			t.Fatal(err)
		}
	}
	approve := storage.RegistrationDecisionCommand{ID: accepted.ID, State: registrationApproved, RequestID: "approve-before-expiry"}
	if _, err := store.DecideRuntimeRegistration(ctx, key, testOwnerBearer, approve); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DecideRuntimeRegistration(ctx, key, testOwnerBearer,
		storage.RegistrationDecisionCommand{ID: rejected.ID, State: registrationRejected}); err != nil {
		t.Fatal(err)
	}
	// Advance the fixture's committed clock without waiting a day.
	db.mu.Lock()
	head := db.heads[key.Tenant]
	head.committedAt = head.committedAt.Add(storage.EnrollmentLifetime + time.Minute)
	db.heads[key.Tenant] = head
	db.mu.Unlock()

	count, err := store.ExpireRuntimeRegistrations(ctx, key.Tenant)
	if err != nil || count != 2 {
		t.Fatalf("expiry closed %d applications, want 2: %v", count, err)
	}
	if count, err := store.ExpireRuntimeRegistrations(ctx, key.Tenant); err != nil || count != 0 {
		t.Fatalf("a second expiry pass closed %d applications: %v", count, err)
	}
	items, err := store.ListRuntimeRegistrations(ctx, key, testOwnerBearer)
	if err != nil || len(items) != 3 {
		t.Fatalf("inbox lost historical applications: %v", err)
	}
	for _, item := range items {
		want := registrationExpired
		if item.ID == rejected.ID {
			want = registrationRejected
		}
		if item.State != want {
			t.Fatalf("application %s state = %s, want %s", item.ID, item.State, want)
		}
	}
	in := storage.RuntimeRegistrationClaim{Tenant: key.Tenant, ID: accepted.ID, Proof: accepted.Proof,
		Credential: "fixture-no-credential-for-expired-registration", RequestID: "claim-after-expiry"}
	credential, err := store.ClaimRuntimeRegistration(ctx, in)
	assertRuntimeFault(t, err, "CONFLICT")
	if credential.Token != "" {
		t.Fatal("an expired registration returned a credential")
	}
	prior, err := store.DecideRuntimeRegistration(ctx, key, testOwnerBearer, approve)
	if err != nil || prior.State != registrationApproved {
		t.Fatalf("expiry changed the historical Owner decision: %v", err)
	}
}

func testScyllaRegistration(t *testing.T, store *TenantStore, key storage.ProjectKey, id string) storage.RuntimeRegistrationSubmission {
	t.Helper()
	invite := storage.RuntimeEnrollmentDraft{ProjectKey: key, OwnerCredential: testOwnerBearer, Scope: "write", Approval: true,
		Code: "fixture-scylla-invitation-for-" + id}
	if _, err := store.CreateRuntimeEnrollment(t.Context(), invite); err != nil {
		t.Fatal(err)
	}
	return storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{Tenant: key.Tenant, ID: id,
		Code: invite.Code, Name: "Enrolled workstation", Proof: strings.Repeat("a3", 32)}, RequestID: "submit-" + id}
}
