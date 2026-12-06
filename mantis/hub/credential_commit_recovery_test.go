// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"crypto/rand"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
)

func credentialCommitFixture(t *testing.T) (*Store, Actor, IssuedAgent, func(bool, context.CancelFunc) *Store) {
	t.Helper()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	live, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	if err := live.Init(ctx); err != nil {
		t.Fatal(err)
	}
	ownerBearer := "test-owner-" + rand.Text()
	owner, err := live.Authenticate(ctx, ownerBearer, ownerBearer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	agent, err := live.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker"})
	if err != nil {
		t.Fatal(err)
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	return live, owner, agent, func(committed bool, afterDecision context.CancelFunc) *Store {
		faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: afterDecision, commitData: committed})
		t.Cleanup(func() { _ = faultDB.Close() })
		broken := *live
		broken.db = faultDB
		return &broken
	}
}

func TestSQLiteCredentialIssuanceReconcilesWithoutASecondWrite(t *testing.T) {
	t.Run("committed", func(t *testing.T) {
		live, owner, agent, inject := credentialCommitFixture(t)
		input := IssueCredentialInput{Label: "Workstation", Channel: "mcp", RequestID: "issue-commit"}
		got, err := inject(true, func() {}).IssueCredential(t.Context(), owner, agent.ID, input)
		if err != nil || got.Token == "" || !got.Independent || got.Generation != 2 {
			t.Fatalf("committed issuance should return the original active credential: %v", err)
		}
		replay, err := live.IssueCredential(t.Context(), owner, agent.ID, input)
		if err != nil || replay.Token != got.Token || replay.TokenID != got.TokenID || !replay.Expires.Equal(got.Expires) {
			t.Fatalf("explicit retry did not return the same issuance: %v", err)
		}
		credentials, err := live.ListCredentials(t.Context(), owner, agent.ID, 0)
		if err != nil || len(credentials.Items) != 2 {
			t.Fatalf("issuance or replay changed the number of credentials: %v", err)
		}
	})

	t.Run("superseded before recovery", func(t *testing.T) {
		live, owner, agent, inject := credentialCommitFixture(t)
		input := IssueCredentialInput{Label: "Workstation", RequestID: "issue-superseded"}
		broken := inject(true, func() {
			items, err := live.ListCredentials(t.Context(), owner, agent.ID, 0)
			if err != nil || len(items.Items) != 2 || !items.Items[0].Independent {
				t.Fatalf("could not observe the committed credential on the peer: %v", err)
			}
			if err := live.RevokeCredential(t.Context(), owner, agent.ID, items.Items[0].TokenID); err != nil {
				t.Fatalf("peer could not revoke the committed credential: %v", err)
			}
		})
		got, err := broken.IssueCredential(t.Context(), owner, agent.ID, input)
		if PublicFault(err).Code != "CONFLICT" || got.Token != "" {
			t.Fatalf("reconciliation should reject disclosure after revocation: %v", err)
		}
	})

	t.Run("rolled back", func(t *testing.T) {
		live, owner, agent, inject := credentialCommitFixture(t)
		input := IssueCredentialInput{Label: "Workstation", Channel: "mcp", RequestID: "issue-rollback"}
		got, err := inject(false, func() {}).IssueCredential(t.Context(), owner, agent.ID, input)
		if PublicFault(err).Code != "COMMIT_UNKNOWN" || got.Token != "" {
			t.Fatalf("rolled-back issuance should remain unknown without a token: %v", err)
		}
		credentials, err := live.ListCredentials(t.Context(), owner, agent.ID, 0)
		if err != nil || len(credentials.Items) != 1 {
			t.Fatalf("reconciliation wrote a credential without a receipt: %v", err)
		}
	})
}

func TestSQLiteCredentialCommandsReconcileCommittedResults(t *testing.T) {
	t.Run("rotate", func(t *testing.T) {
		live, owner, agent, inject := credentialCommitFixture(t)
		input := RotateCredentialInput{LifetimeSeconds: 3600, RequestID: "rotate-commit"}
		current, err := inject(true, func() {}).RotateCredentials(t.Context(), owner, agent.ID, input)
		if err != nil || current.Token == "" || current.Token == agent.Token || current.Generation != 2 {
			t.Fatalf("rotation should recover the original primary token: %v", err)
		}
		replay, err := live.RotateCredentials(t.Context(), owner, agent.ID, input)
		if err != nil || replay.TokenID != current.TokenID || replay.Token != current.Token {
			t.Fatalf("rotation retry changed the primary credential: %v", err)
		}
	})

	t.Run("renew", func(t *testing.T) {
		live, owner, agent, inject := credentialCommitFixture(t)
		short, err := live.RotateCredentials(t.Context(), owner, agent.ID, RotateCredentialInput{LifetimeSeconds: 3600})
		if err != nil {
			t.Fatal(err)
		}
		input := RenewCredentialInput{LifetimeSeconds: 7200, RequestID: "renew-commit"}
		current, err := inject(true, func() {}).RenewCredentials(t.Context(), owner, agent.ID, input)
		if err != nil || current.Token != "" || current.TokenID != short.TokenID || !current.Expires.After(short.Expires) {
			t.Fatalf("renewal should recover the extended expiry without revealing a token: %v", err)
		}
		replay, err := live.RenewCredentials(t.Context(), owner, agent.ID, input)
		if err != nil || !replay.Expires.Equal(current.Expires) {
			t.Fatalf("renewal retry extended the expiry a second time: %v", err)
		}
	})

	t.Run("revoke", func(t *testing.T) {
		live, owner, agent, inject := credentialCommitFixture(t)
		current, err := live.IssueCredential(t.Context(), owner, agent.ID, IssueCredentialInput{Label: "Workstation"})
		if err != nil {
			t.Fatal(err)
		}
		requestID := "revoke-commit"
		if err := inject(true, func() {}).revokeCredential(t.Context(), owner, agent.ID, current.TokenID, requestID); err != nil {
			t.Fatalf("revocation should recover the completed acknowledgment: %v", err)
		}
		credentials, err := live.ListCredentials(t.Context(), owner, agent.ID, 0)
		if err != nil || len(credentials.Items) != 2 || credentials.Items[0].TokenID != current.TokenID ||
			credentials.Items[0].Revoked == nil || credentials.Items[1].Revoked != nil {
			t.Fatalf("revocation did not disable exactly the original target: %v", err)
		}
		if err := live.revokeCredential(t.Context(), owner, agent.ID, credentials.Items[1].TokenID, requestID); PublicFault(err).Code != "CONFLICT" {
			t.Fatalf("same request ID should reject a different revocation target: %v", err)
		}
	})
}
