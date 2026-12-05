// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaPrimaryCredentialReceiptsAndImmediatePredecessor(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	issue := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		Lifetime: time.Hour, NewCredential: "separate-token-remains-active", Channel: storage.CredentialChannelBoth}
	independent, err := source.IssueRuntimeCredential(ctx, issue)
	if err != nil {
		t.Fatal(err)
	}
	rotation := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		Lifetime: time.Hour, Grace: time.Minute, NewCredential: "first-primary-replacement", RequestID: "rotate-first"}
	db.loseCASReply = true
	committed, err := source.RotateRuntimeAgent(ctx, rotation)
	if err != nil || committed.Token != rotation.NewCredential {
		t.Fatalf("could not prove rotation after losing the commit reply: %v", err)
	}
	replay := rotation
	replay.NewCredential = "replacement-key-must-not-be-used-on-replay"
	first, err := peer.RotateRuntimeAgent(ctx, replay)
	if err != nil || !first.Expires.Equal(committed.Expires) || first.Token != committed.Token || first.TokenID != committed.TokenID ||
		first.PreviousExpiresAt == nil || first.Generation != independent.Generation+1 {
		t.Fatalf("rotation did not recover the original generation %d and expiry: %v", first.Generation, err)
	}
	if _, err := peer.AuthenticateRuntime(ctx, key.Tenant, testAgentBearer); err != nil {
		t.Fatalf("the former primary is unavailable during its grace: %v", err)
	}
	changed := rotation
	changed.Grace = 0
	_, err = peer.RotateRuntimeAgent(ctx, changed)
	assertRuntimeFault(t, err, "CONFLICT")

	renewal := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		Lifetime: 2 * time.Hour, RequestID: "renew-first"}
	db.loseCASReply = true
	renewed, err := peer.RenewRuntimeAgent(ctx, renewal)
	if err != nil || renewed.TokenID != first.TokenID || !renewed.Expires.After(first.Expires) {
		t.Fatalf("could not prove the new expiry after losing the renewal reply: %v", err)
	}
	updated, err := source.RenewRuntimeAgent(ctx, renewal)
	if err != nil || updated.TokenID != renewed.TokenID || !updated.Expires.Equal(renewed.Expires) {
		t.Fatalf("renewal did not recover the original expiry for the first primary: %v", err)
	}
	rotation.RequestID, rotation.NewCredential = "rotate-second", "second-primary-replacement"
	second, err := source.RotateRuntimeAgent(ctx, rotation)
	if err != nil || second.PreviousExpiresAt == nil || second.Generation != first.Generation+1 {
		t.Fatalf("second rotation returned generation %d, error %v", second.Generation, err)
	}
	_, err = peer.AuthenticateRuntime(ctx, key.Tenant, testAgentBearer)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	for _, bearer := range []string{first.Token, second.Token, independent.Token} {
		if _, err := peer.AuthenticateRuntime(ctx, key.Tenant, bearer); err != nil {
			t.Fatalf("active primary, predecessor or independent credential rejected: %v", err)
		}
	}
	_, err = source.RotateRuntimeAgent(ctx, replay)
	assertRuntimeFault(t, err, "CONFLICT")
	rows, err := peer.ListRuntimeCredentials(ctx, rotation, 0)
	if err != nil || len(rows) != 4 || rows[0].Independent || rows[1].Independent || !rows[2].Independent || rows[3].State != "revoked" {
		t.Fatalf("primary and independent generations were not distinguished: %+v, %v", rows, err)
	}
	page, err := source.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 4 || page.Items[1].Kind != "agent_credential_rotated" ||
		page.Items[2].Kind != "agent_credential_renewed" || page.Items[3].Kind != "agent_credential_rotated" {
		t.Fatalf("replays duplicated or reordered audit events: %+v, %v", page, err)
	}
}

func TestScyllaPrimaryCredentialReactivationRejectsAllOlderBearers(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		Lifetime: time.Hour, NewCredential: "issued-before-agent-was-disabled", Channel: storage.CredentialChannelBoth}
	independent, err := source.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.RevokeRuntimeAgent(ctx, key.Tenant, testOwnerBearer, in.AgentID); err != nil {
		t.Fatal(err)
	}
	_, err = peer.RenewRuntimeAgent(ctx, in)
	assertRuntimeFault(t, err, "CONFLICT")
	in.NewCredential, in.Grace = "new-primary-after-agent-activation", time.Minute
	current, err := peer.RotateRuntimeAgent(ctx, in)
	if err != nil || current.PreviousExpiresAt != nil {
		t.Fatalf("reactivation granted grace to an invalid predecessor: %v", err)
	}
	if _, err := source.AuthenticateRuntime(ctx, key.Tenant, current.Token); err != nil {
		t.Fatalf("reactivated Agent cannot use its replacement: %v", err)
	}
	view, err := peer.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := view.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	for _, retired := range []string{testAgentBearer, independent.Token} {
		_, err := source.AuthenticateRuntime(ctx, key.Tenant, retired)
		assertRuntimeFault(t, err, "UNAUTHORIZED")
		legacy, found, err := record[struct{ Expires time.Time }](ctx, view, credentialKey(retired))
		if err != nil || !found || legacy.Expires.After(view.observedTime()) {
			t.Fatalf("a legacy reader could restore an old token: found=%t, expires=%s, error=%v", found, legacy.Expires, err)
		}
	}
}
