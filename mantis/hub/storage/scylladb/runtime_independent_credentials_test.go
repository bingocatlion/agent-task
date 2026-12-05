// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaIndependentCredentialRecoversIssuanceAndRevocation(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	ctx := t.Context()
	peer := &TenantStore{db: db}
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-independent-credential-one", RequestID: "issue-one", Channel: storage.CredentialChannelBoth,
		Lifetime: time.Hour, Label: "Original label"}
	db.failBeforeCAS = true
	if got, err := writer.IssueRuntimeCredential(ctx, in); !errors.Is(err, ErrCommitUnknown) || got.Token != "" {
		t.Fatalf("a failed publication disclosed the result: token present %t, error %v", got.Token != "", err)
	}
	if got, err := peer.ListRuntimeCredentials(ctx, in, 0); err != nil || len(got) != 1 {
		t.Fatalf("unpublished token became visible: credentials %d, error %v", len(got), err)
	}
	db.loseCASReply = true
	if got, err := writer.IssueRuntimeCredential(ctx, in); !errors.Is(err, ErrCommitUnknown) || got.Token != "" {
		t.Fatalf("unknown publication disclosed the result: token present %t, error %v", got.Token != "", err)
	}
	in.NewCredential = "fixture-retry-must-not-be-issued"
	issued, err := peer.IssueRuntimeCredential(ctx, in)
	if err != nil || issued.Token == "" || issued.Token == in.NewCredential || issued.Actor.Project != key.Project {
		t.Fatalf("the original issuance receipt was not recovered: generation %d, error %v", issued.Generation, err)
	}
	changed := in
	changed.Label = "Changed label"
	_, err = writer.IssueRuntimeCredential(ctx, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	page, err := peer.ListRuntimeCredentials(ctx, in, issued.Generation)
	if err != nil || len(page) != 1 || page[0].Generation != 1 || page[0].Independent {
		t.Fatalf("exclusive generation cursor returned %+v, %v", page, err)
	}

	in.TokenID = issued.TokenID
	db.loseCASReply = true
	if err := writer.RevokeRuntimeCredential(ctx, in); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("lost revocation reply returned %v", err)
	}
	if err := peer.RevokeRuntimeCredential(ctx, in); err != nil {
		t.Fatal(err)
	}
	changed = in
	changed.TokenID = in.AgentID
	assertRuntimeFault(t, writer.RevokeRuntimeCredential(ctx, changed), "CONFLICT")
	_, err = peer.AuthenticateRuntime(ctx, key.Tenant, issued.Token)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	if _, err := peer.AuthenticateRuntime(ctx, key.Tenant, testAgentBearer); err != nil {
		t.Fatalf("single-token revocation disabled the primary credential: %v", err)
	}
	_, err = peer.IssueRuntimeCredential(ctx, in)
	assertRuntimeFault(t, err, "CONFLICT")
	page, err = peer.ListRuntimeCredentials(ctx, in, 0)
	if err != nil || len(page) != 2 || !page[0].Independent || page[0].State != "revoked" || page[0].Revoked == nil ||
		!page[0].Expires.Equal(issued.Expires) {
		t.Fatalf("revoked metadata was not preserved: %+v, %v", page, err)
	}
	view, err := peer.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	legacy, found, err := record[struct{ Expires time.Time }](ctx, view, credentialKey(issued.Token))
	if closeErr := view.Close(ctx); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil || !found || legacy.Expires.After(view.observedTime()) {
		t.Fatalf("the legacy credential reader can still accept the token: found %t, expiry %s, error %v", found, legacy.Expires, err)
	}
	events, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(events.Items) != 2 || events.Items[0].Kind != "agent_credential_issued" || events.Items[1].Kind != "agent_credential_revoked" {
		t.Fatalf("replays appended duplicate events: %+v, %v", events, err)
	}
}

func TestScyllaIndependentCredentialRevocationFencesAnInFlightCommand(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	ctx := t.Context()
	peer := &TenantStore{db: db}
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-in-flight-independent-token", RequestID: "issue-fenced", Channel: storage.CredentialChannelBoth, Lifetime: time.Hour}
	issued, err := writer.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	in.TokenID = issued.TokenID
	db.beforeCAS = func() {
		db.beforeCAS = nil
		if err := peer.RevokeRuntimeCredential(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := writer.CreateRuntimeTasks(ctx, taskBatch(key, issued.Token, "rejected-before-publish"))
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	if len(rows) != 0 {
		t.Fatal("the revoked credential published a task")
	}
	board, err := peer.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil || len(board.Tasks) != 0 || board.Cursor != 2 {
		t.Fatalf("revocation did not fence task and event together: %+v, %v", board, err)
	}
}
