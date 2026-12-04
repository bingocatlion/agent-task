// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
	"time"
)

// TestIssueCredentialRecoversLostReplyAndChecksActiveToken exercises the actual SQLite commit boundary.
func TestIssueCredentialRecoversLostReplyAndChecksActiveToken(t *testing.T) {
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
	const ownerToken = "fixture-owner-with-recoverable-issuance"
	owner, err := live.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	agent, err := live.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Test Agent", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *live
	broken.db = faultDB
	input := IssueCredentialInput{Label: "Workstation", LifetimeSeconds: 7200, Channel: "mcp", RequestID: "issue-retry"}
	if got, err := broken.IssueCredential(canceled, owner, agent.ID, input); PublicFault(err).Code != "COMMIT_UNKNOWN" || got.Token != "" {
		t.Fatalf("expected a committed issuance with a lost reply: %v", err)
	}
	first, err := live.IssueCredential(ctx, owner, agent.ID, input)
	if err != nil || first.Token == "" || first.Generation != 2 || !first.Independent {
		t.Fatalf("did not recover the originally issued credential: %v", err)
	}
	replayed, err := live.IssueCredential(ctx, owner, agent.ID, input)
	if err != nil || replayed.TokenID != first.TokenID || replayed.Token != first.Token || !replayed.Expires.Equal(first.Expires) {
		t.Fatalf("request replay returned a different credential: %v", err)
	}
	changed := input
	changed.Channel = "rest"
	if got, err := live.IssueCredential(ctx, owner, agent.ID, changed); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("changed channel reused the issuance receipt: %v", err)
	}
	var body []byte
	var tokens, events int
	if err := live.db.QueryRowContext(ctx, `SELECT body,
		(SELECT count(*) FROM agent_credentials WHERE independent=1),
		(SELECT count(*) FROM events WHERE kind='agent_credential_issued')
		FROM command_receipts WHERE kind='credential-issuance' AND request_id=?`, input.RequestID).Scan(&body, &tokens, &events); err != nil ||
		tokens != 1 || events != 1 || len(body) < 32 || bytes.Contains(body, []byte(first.Token)) || bytes.Contains(body, []byte(ownerToken)) {
		t.Fatalf("expected one encrypted receipt, one token and one event: tokens=%d events=%d (%v)", tokens, events, err)
	}
	expired := *live
	expired.now = func() time.Time { return first.Expires }
	if got, err := expired.IssueCredential(ctx, owner, agent.ID, input); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("replay disclosed an expired credential: %v", err)
	}
	if err := live.RevokeCredential(ctx, owner, agent.ID, first.TokenID); err != nil {
		t.Fatal(err)
	}
	if got, err := live.IssueCredential(ctx, owner, agent.ID, input); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("replay disclosed a revoked credential: %v", err)
	}
}
