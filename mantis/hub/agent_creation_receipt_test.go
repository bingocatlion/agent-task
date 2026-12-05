// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
)

func TestOwnerAgentCreationReconcilesOnlyTheOriginalActiveCredential(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	writer := open()
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerKey = "owner-agent-creation-commit-fixture"
	owner, err := writer.Authenticate(ctx, ownerKey, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	input := AgentInput{Project: "demo", Name: "Worker", RequestID: "create-original"}
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: cancel})
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *writer
	broken.db = faultDB
	if got, err := broken.CreateAgent(interrupted, owner, input); got.Token != "" || PublicFault(err).Code != "COMMIT_UNKNOWN" || interrupted.Err() == nil {
		t.Fatalf("expected an unknown commit without a credential in the response, got %v", err)
	}
	peer := open()
	input.Scope = "write"
	created, err := peer.CreateAgent(ctx, owner, input)
	if err != nil || created.Token == "" || created.Scope != "write" {
		t.Fatalf("original Agent could not be recovered: %v", err)
	}
	active, err := peer.Authenticate(ctx, created.Token, ownerKey)
	if err != nil || active.ID != created.ID {
		t.Fatalf("recovered credential cannot authenticate the created identity: %v", err)
	}
	if got, err := peer.CreateAgent(ctx, owner, input); err != nil || got.ID != created.ID || got.Token != created.Token || !got.Expires.Equal(created.Expires) {
		t.Fatalf("replay changed the original response: %v", err)
	}
	changed := input
	changed.Name = "A different worker"
	if got, err := peer.CreateAgent(ctx, owner, changed); got.Token != "" || PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed input reused the original request ID: %v", err)
	}
	if got, err := peer.CreateReviewer(ctx, owner, ReviewerInput{Project: input.Project, Name: input.Name, RequestID: input.RequestID}); got.Token != "" || PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("reviewer creation reused an Agent receipt: %v", err)
	}
	if got, err := peer.CreateAgent(ctx, active, input); got.Token != "" || PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("a non-Owner could recover a credential: %v", err)
	}
	const replacementKey = "another-owner-agent-creation-fixture"
	replacement, err := peer.Authenticate(ctx, replacementKey, replacementKey)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := peer.CreateAgent(ctx, replacement, input); got.Token != "" || PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("a different Owner key opened the receipt: %v", err)
	}
	var body []byte
	var count, events int
	if err := peer.db.QueryRowContext(ctx, `SELECT body,
		(SELECT count(*) FROM agents WHERE project='demo'),
		(SELECT count(*) FROM events WHERE project='demo' AND kind='agent_created')
		FROM command_receipts WHERE project='demo' AND kind='agent-creation' AND request_id=?`, input.RequestID).
		Scan(&body, &count, &events); err != nil || count != 1 || events != 1 || bytes.Contains(body, []byte(created.Token)) {
		t.Fatalf("expected one Agent, one audit event and a sealed receipt: %d, %d (%v)", count, events, err)
	}
	if _, err := writer.RotateCredentials(ctx, owner, created.ID, RotateCredentialInput{GraceSeconds: 300}); err != nil {
		t.Fatal(err)
	}
	if got, err := peer.CreateAgent(ctx, owner, input); got.Token != "" || PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("replay disclosed a superseded primary credential during its grace period: %v", err)
	}
}
