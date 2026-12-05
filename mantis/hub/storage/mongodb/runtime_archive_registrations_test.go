// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoRuntimeArchiveProjectsEnrollmentAndRegistration(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	stamp := time.Unix(1700000010, 0).UTC()
	invite := enrollmentDocument{ID: enrollmentID{Tenant: tenant, Digest: digestCredential("fixture-invitation")},
		Project: "build", Scope: "write", Approval: true, Expires: stamp.Add(time.Hour), Used: &stamp}
	registration := registrationDocument{ID: registrationID{Tenant: tenant, Registration: "enrolled"}, NeedsReview: true,
		ProofDigest: digestCredential("fixture-proof"), Value: storage.RuntimeRegistration{ID: "enrolled", Project: "build", Name: "Enrolled Agent",
			Scope: "write", State: registrationPending, Created: stamp, Updated: stamp, Expires: stamp.Add(time.Hour)}}
	fixture[enrollmentCollection] = []any{invite}
	fixture[registrationCollection] = []any{registration}
	key := storage.RegistrationSubmissionKey(invite.Project, invite.ID.Digest, "original-submit")
	body, err := json.Marshal(storage.RegistrationReference{ID: registration.ID.Registration})
	if err != nil {
		t.Fatal(err)
	}
	receipt := taskResultReceipt{ID: receiptID{Scope: projectID{Tenant: tenant, Project: invite.Project},
		Kind: key.Kind, Principal: key.Principal, Request: key.RequestID}, Count: 1,
		Fingerprint: digestCredential(registration.Value.Name), CredentialFingerprint: registration.ProofDigest, Body: body}
	fixture[receiptCollection] = append(fixture[receiptCollection], receipt)
	data := encodeRuntimeArchive(t, fixture)

	image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err != nil {
		t.Fatal(err)
	}
	if image.Unmapped[enrollmentCollection] != 0 || image.Unmapped[registrationCollection] != 0 {
		t.Fatalf("invitation and registration must be mapped to the target, got deferred %v", image.Unmapped)
	}
	projected := image.CutoverProjection(stamp, nil).Registrations
	if len(projected.Invitations) != 1 || len(projected.Applications) != 1 || len(projected.Receipts) != 1 ||
		projected.Invitations[0].Used == nil || !projected.Invitations[0].Used.Equal(stamp) || projected.Applications[0].State != registrationPending ||
		projected.Receipts[0].CommandKey != key || !bytes.Equal(projected.Receipts[0].Receipt.Body, body) {
		t.Fatal("projection must preserve the consumed invitation, pending registration and unchanged receipt")
	}

	t.Run("reject a submission receipt with another registration proof", func(t *testing.T) {
		receipt.CredentialFingerprint = digestCredential("other-fixture-proof")
		fixture[receiptCollection][len(fixture[receiptCollection])-1] = receipt
		data := encodeRuntimeArchive(t, fixture)
		_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err == nil || !strings.Contains(err.Error(), "registration receipt has invalid source binding") {
			t.Fatalf("preflight must reject the changed proof binding, got %v", err)
		}
	})

	t.Run("preserve the original Owner decision receipt", func(t *testing.T) {
		fixture[receiptCollection][len(fixture[receiptCollection])-1] = taskResultReceipt{ID: receipt.ID, Count: receipt.Count,
			Fingerprint: digestCredential(registration.Value.Name), CredentialFingerprint: registration.ProofDigest, Body: body}
		registration.Value.State, registration.NeedsReview = registrationApproved, false
		registration.Value.Updated = stamp.Add(time.Second)
		fixture[registrationCollection][0] = registration
		decision := storage.RegistrationDecisionCommand{ID: registration.Value.ID, State: registrationApproved, RequestID: "approve-original"}
		decisionKey := decision.ReceiptKey(invite.Project)
		result, err := json.Marshal(registration.Value)
		if err != nil {
			t.Fatal(err)
		}
		fixture[receiptCollection] = append(fixture[receiptCollection], taskResultReceipt{ID: receiptID{Scope: receipt.ID.Scope,
			Kind: decisionKey.Kind, Principal: decisionKey.Principal, Request: decisionKey.RequestID},
			Count: 1, Fingerprint: digestCredential(string(decision.ReceiptPayload())), Body: result})
		data := encodeRuntimeArchive(t, fixture)
		image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err != nil {
			t.Fatal(err)
		}
		if len(image.Registrations.Receipts) != 2 || image.Registrations.Receipts[1].CommandKey != decisionKey ||
			!bytes.Equal(image.Registrations.Receipts[1].Receipt.Body, result) {
			t.Fatal("projection must preserve the Owner decision receipt and its original result")
		}
	})
}
