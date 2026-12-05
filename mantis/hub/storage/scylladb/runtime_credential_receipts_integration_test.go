//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesCredentialCommandsAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	home, neighbour := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	before := liveProjectCursor(t, peer, home)
	base := storage.RuntimeCredentialChange{Tenant: home.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer}
	advance := func(label string) func() error {
		return func() error {
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(neighbour, testOwnerBearer, label)); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
	}

	issue := base
	issue.RequestID, issue.NewCredential, issue.Lifetime = "issue-credential", "fixture-lost-issuance-reply", time.Hour
	issue.Channel, issue.Label = storage.CredentialChannelBoth, "Original fixture credential"
	issueCredential := func(s *TenantStore) (storage.RuntimeIssuedCredential, error) {
		return s.IssueRuntimeCredential(ctx, issue)
	}
	faults.failBefore = context.DeadlineExceeded
	unpublished, err := issueCredential(writer)
	if !errors.Is(err, ErrCommitUnknown) || unpublished.Token != "" || liveProjectCursor(t, peer, home) != before {
		t.Fatalf("prepublication failure disclosed a credential or changed the project cursor: %v", err)
	}
	_, err = peer.AuthenticateRuntime(ctx, home.Tenant, issue.NewCredential)
	assertRuntimeFault(t, err, "UNAUTHORIZED")

	faults.interruptResult = advance("after-credential-issue")
	issued := requireRuntimeCommandReceipt(t, writer, peer, "independent credential issuance", issueCredential)
	if issued.Token != issue.NewCredential || issued.TokenID == "" || issued.Actor.Project != home.Project {
		t.Fatal("issuance did not restore the original credential and grant")
	}
	reissued := issue
	reissued.NewCredential = "fixture-regenerated-issuance-bearer"
	if got, err := peer.IssueRuntimeCredential(ctx, reissued); err != nil || !reflect.DeepEqual(got, issued) {
		t.Fatalf("regenerated bearer changed the original issuance response: %v", err)
	}

	rotate := base
	rotate.RequestID, rotate.NewCredential, rotate.Lifetime = "rotate-credential", "fixture-lost-rotation-reply", time.Hour
	rotate.Grace = time.Minute
	faults.interruptResult = advance("after-credential-rotation")
	rotated := requireRuntimeCommandReceipt(t, writer, peer, "primary rotation", func(s *TenantStore) (storage.RuntimeCredentialRotation, error) {
		return s.RotateRuntimeAgent(ctx, rotate)
	})
	if rotated.Token != rotate.NewCredential || rotated.Generation != issued.Generation+1 || rotated.PreviousExpiresAt == nil {
		t.Fatal("rotation lost the original generation or grace period")
	}

	renew := base
	renew.RequestID, renew.Lifetime = "renew-credential", 2*time.Hour
	faults.interruptResult = advance("after-credential-renewal")
	renewed := requireRuntimeCommandReceipt(t, writer, peer, "primary renewal", func(s *TenantStore) (storage.RuntimeCredentialMetadata, error) {
		return s.RenewRuntimeAgent(ctx, renew)
	})
	if renewed.TokenID != rotated.TokenID || !renewed.Expires.After(rotated.Expires) {
		t.Fatal("renewal lost the original expiry or changed credential identity")
	}
	altered := renew
	altered.Lifetime += time.Hour
	_, err = peer.RenewRuntimeAgent(ctx, altered)
	assertRuntimeFault(t, err, "CONFLICT")

	revoke := base
	revoke.RequestID, revoke.TokenID = "revoke-credential", issued.TokenID
	faults.interruptResult = advance("after-credential-revocation")
	if err := writer.RevokeRuntimeCredential(ctx, revoke); err != nil {
		t.Fatalf("revocation did not recover the committed acknowledgment: %v", err)
	}
	if err := peer.RevokeRuntimeCredential(ctx, revoke); err != nil {
		t.Fatal(err)
	}
	_, err = peer.AuthenticateRuntime(ctx, home.Tenant, issued.Token)
	assertRuntimeFault(t, err, "UNAUTHORIZED")

	cancelled := renew
	cancelled.RequestID, cancelled.Lifetime = "cancelled-renewal", 3*time.Hour
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	faults.interruptResult = func() error {
		cancel()
		return context.DeadlineExceeded
	}
	unconfirmed, err := writer.RenewRuntimeAgent(requestCtx, cancelled)
	if !errors.Is(err, ErrCommitUnknown) || unconfirmed.TokenID != "" {
		t.Fatalf("cancelled renewal disclosed an unconfirmed result: %v", err)
	}
	confirmed, err := peer.RenewRuntimeAgent(ctx, cancelled)
	if err != nil || confirmed.TokenID != rotated.TokenID || !confirmed.Expires.After(renewed.Expires) {
		t.Fatalf("peer could not recover the renewal after cancellation: %v", err)
	}

	issue.RequestID, issue.NewCredential = "issue-then-revoke", "fixture-revoked-before-issuance-reply"
	faults.interruptResult = func() error {
		items, err := peer.ListRuntimeCredentials(ctx, base, 0)
		if err != nil || len(items) == 0 || !items[0].Independent {
			t.Fatalf("could not identify the committed independent credential: %v", err)
		}
		disable := base
		disable.RequestID, disable.TokenID = "revoke-before-reply", items[0].TokenID
		if err := peer.RevokeRuntimeCredential(ctx, disable); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	disabled, err := issueCredential(writer)
	assertRuntimeFault(t, err, "CONFLICT")
	if disabled.Token != "" {
		t.Fatal("reconciliation disclosed a credential revoked before the response")
	}

	rotate.RequestID, rotate.NewCredential, rotate.Grace = "superseded-rotation", "fixture-superseded-primary", 0
	replacement := rotate
	replacement.RequestID, replacement.NewCredential = "later-rotation", "fixture-current-primary"
	faults.interruptResult = func() error {
		if _, err := peer.RotateRuntimeAgent(ctx, replacement); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	superseded, err := writer.RotateRuntimeAgent(ctx, rotate)
	assertRuntimeFault(t, err, "CONFLICT")
	if superseded.Token != "" {
		t.Fatal("reconciliation disclosed a superseded primary")
	}
	if actor, err := peer.AuthenticateRuntime(ctx, home.Tenant, replacement.NewCredential); err != nil || actor.ID != base.AgentID {
		t.Fatalf("reconciliation disturbed the later primary credential: %v", err)
	}

	page, err := peer.ReadRuntimeProjectEvents(ctx, home, testOwnerBearer, before, true)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, event := range page.Items {
		kinds = append(kinds, event.Kind)
	}
	want := []string{"agent_credential_issued", "agent_credential_rotated", "agent_credential_renewed", "agent_credential_revoked",
		"agent_credential_renewed", "agent_credential_issued", "agent_credential_revoked", "agent_credential_rotated", "agent_credential_rotated"}
	if !reflect.DeepEqual(kinds, want) || page.Next != before+int64(len(want)) {
		t.Fatalf("credential reconciliation changed the project event stream: %v", kinds)
	}
	t.Log("Four credential commands reconciled after head advancement; cancellation, revoked and superseded bearers and nine unique events verified")
}
