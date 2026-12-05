// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
)

func TestRevokeCredentialRESTReconcilesUnknownCommitWithoutRevokingAnotherToken(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "hub.sqlite")
	live, err := Open(dbPath, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	if err := live.Init(ctx); err != nil {
		t.Fatal(err)
	}
	ownerToken := randomID("owner_")
	owner, err := live.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	agent, err := live.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Device Agent", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	issue := func(label string) AgentCredentialStatus {
		t.Helper()
		issued, err := live.IssueCredential(ctx, owner, agent.ID, IssueCredentialInput{Label: label})
		if err != nil {
			t.Fatal(err)
		}
		return issued
	}
	first, second := issue("Stale device"), issue("Active device")
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *live
	broken.db = faultDB
	request := func(ctx context.Context, store *Store, bearer, tokenID string) *httptest.ResponseRecorder {
		t.Helper()
		handler, err := NewHandler(store, ownerToken)
		if err != nil {
			t.Fatal(err)
		}
		path := APIPrefix + "/agents/" + agent.ID + "/credentials/" + tokenID + "?request_id=revoke-retry"
		req := httptest.NewRequestWithContext(ctx, http.MethodDelete, path, nil)
		req.Header.Set("Authorization", "Bearer "+bearer)
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		return out
	}
	if got := request(ctx, &broken, ownerToken, first.TokenID); got.Code != http.StatusServiceUnavailable ||
		!strings.Contains(got.Body.String(), `"COMMIT_UNKNOWN"`) {
		t.Fatalf("expected a recoverable unknown commit, got HTTP %d %s", got.Code, got.Body)
	}
	if interrupted.Err() == nil {
		t.Fatal("the commit fault did not fire")
	}
	if got := request(ctx, live, ownerToken, first.TokenID); got.Code != http.StatusOK {
		t.Fatalf("same request did not reconcile: HTTP %d %s", got.Code, got.Body)
	}
	if got := request(ctx, live, ownerToken, second.TokenID); got.Code != http.StatusConflict {
		t.Fatalf("changed token ID did not conflict: HTTP %d %s", got.Code, got.Body)
	}
	if got := request(ctx, live, second.Token, first.TokenID); got.Code != http.StatusForbidden {
		t.Fatalf("non-Owner replay was not denied: HTTP %d %s", got.Code, got.Body)
	}
	if _, err := live.Authenticate(ctx, first.Token, ownerToken); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("revoked credential still authenticates: %v", err)
	}
	if _, err := live.Authenticate(ctx, second.Token, ownerToken); err != nil {
		t.Fatalf("unrelated credential was revoked: %v", err)
	}
	var events, receipts int
	err = live.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM events WHERE kind='agent_credential_revoked'),
		(SELECT count(*) FROM command_receipts WHERE kind='credential-revocation' AND request_id='revoke-retry')`).Scan(&events, &receipts)
	if err != nil || events != 1 || receipts != 1 {
		t.Fatalf("expected one revocation event and receipt, got %d and %d: %v", events, receipts, err)
	}
}
