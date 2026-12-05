// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaEnrollmentPublishesInvitationCredentialEventAndReceiptTogether(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	draft := storage.RuntimeEnrollmentDraft{ProjectKey: key, OwnerCredential: testOwnerBearer,
		Code: "scylla-runtime-enrollment-invitation", Scope: "write"}
	if _, err := writer.CreateRuntimeEnrollment(ctx, draft); err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{
		Tenant: key.Tenant, ID: "new-worker", Name: "New worker", Code: draft.Code, Proof: strings.Repeat("a3", 32),
		Credential: "scylla-runtime-enrollment-credential",
	}, RequestID: "first-direct-enrollment"}
	receipt := storage.CommandKey{Project: key.Project, Principal: "@invitation:" + contentRef([]byte(draft.Code)),
		Kind: storage.DirectEnrollmentKind, RequestID: in.RequestID}
	db.beforeCAS = func() {
		db.beforeCAS = nil
		view, err := peer.Read(ctx, key.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		invite, found, err := record[runtimeEnrollment](ctx, view, enrollmentKey(draft.Code))
		if err != nil || !found || invite.Used != nil {
			t.Fatalf("the invitation changed before publication: %v", err)
		}
		for _, node := range []string{credentialKey(in.Credential), credentialReceiptKey(receipt), eventKey(key.Project, 1)} {
			if _, exists, err := view.Get(ctx, node); exists || err != nil {
				t.Fatalf("the enrollment was partially visible before publication: %v", err)
			}
		}
	}
	db.loseCASReply = true
	committed, err := writer.EnrollRuntimeAgentWithReceipt(ctx, in)
	if err != nil || committed.Actor.ID != in.ID || committed.Token != in.Credential {
		t.Fatalf("direct enrollment did not recover the committed credential: %v", err)
	}
	retry := in
	retry.ID, retry.Credential = "retry-worker", "new-unused-retry-credential"
	got, err := peer.EnrollRuntimeAgentWithReceipt(ctx, retry)
	if err != nil || got.Actor != committed.Actor || got.Token != committed.Token || !got.Expires.Equal(committed.Expires) {
		t.Fatalf("peer did not recover the original enrollment: %v", err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 1 || page.Items[0].Kind != "agent_enrolled" || page.Items[0].Actor != in.ID {
		t.Fatalf("expected exactly one committed enrollment event: %v", err)
	}
}
