// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaCredentialActivityRecordsOnlyUsedToken(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	peer := &TenantStore{db: db}
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-secondary-for-identity-activity", Channel: storage.CredentialChannelBoth, Lifetime: time.Hour}
	issued, err := source.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Millisecond).Add(time.Second)
	db.leaseNow = at
	if report, err := source.ReportRuntimeIdentity(ctx, key.Tenant, issued.Token, storage.RuntimePresence{}); err != nil || report.Actor.ID != in.AgentID {
		t.Fatalf("credential identity was not returned: %v", err)
	}
	items, err := peer.ListRuntimeCredentials(ctx, in, 0)
	if err != nil || len(items) != 2 || items[0].TokenID != issued.TokenID || items[0].LastUsed == nil ||
		!items[0].LastUsed.Equal(at) || items[1].LastUsed != nil {
		t.Fatalf("the identity report failed to update only its exact credential: %+v, %v", items, err)
	}
}

func TestScyllaCredentialActivityCoalescesAcrossSessions(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	peer := &TenantStore{db: db}
	start := time.Now().UTC().Truncate(time.Millisecond).Add(time.Second)
	db.leaseNow = start
	if _, err := source.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{}); err != nil {
		t.Fatal(err)
	}
	first, err := db.readHead(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	db.leaseNow = start.Add(storage.AgentCredentialObservationInterval - time.Millisecond)
	if _, err := peer.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{}); err != nil {
		t.Fatal(err)
	}
	afterRead, err := db.readHead(ctx, key.Tenant)
	if err != nil || afterRead != first {
		t.Fatalf("reading within the observation interval republished the tenant: %v", err)
	}

	db.leaseNow = start.Add(storage.AgentCredentialObservationInterval)
	results := make(chan error, 2)
	for _, store := range []*TenantStore{source, peer} {
		go func() {
			_, err := store.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{})
			results <- err
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	current, err := db.readHead(ctx, key.Tenant)
	if err != nil || current.revision != first.revision+1 {
		t.Fatalf("concurrent observations should publish one new root: %v", err)
	}
	items, err := peer.ListRuntimeCredentials(ctx, storage.RuntimeCredentialChange{
		Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
	}, 0)
	if err != nil || len(items) != 1 || items[0].LastUsed == nil || !items[0].LastUsed.Equal(db.leaseNow) {
		t.Fatalf("the next observation did not advance at the exact interval: %+v, %v", items, err)
	}
}

func TestScyllaCredentialActivityRechecksRevocationAtPublication(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	peer := &TenantStore{db: db}
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-identity-activity-revoked-before-publication", Channel: storage.CredentialChannelMCP, Lifetime: time.Hour}
	issued, err := source.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	in.TokenID = issued.TokenID
	rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	_, err = source.ReportRuntimeIdentity(rest, key.Tenant, issued.Token, storage.RuntimePresence{})
	assertRuntimeFault(t, err, "FORBIDDEN")
	db.beforeCAS = func() {
		db.beforeCAS = nil
		if err := peer.RevokeRuntimeCredential(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	_, err = source.ReportRuntimeIdentity(mcp, key.Tenant, issued.Token, storage.RuntimePresence{})
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	items, err := peer.ListRuntimeCredentials(ctx, in, 0)
	if err != nil || len(items) != 2 || items[0].State != "revoked" || items[0].LastUsed != nil {
		t.Fatalf("a denied or fenced identity report changed credential activity: %+v, %v", items, err)
	}
}

func TestScyllaCredentialActivityRecoversLostObservationReply(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	peer := &TenantStore{db: db}
	before, err := db.readHead(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	db.failBeforeCAS = true
	if report, err := source.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{}); err != nil || report.Actor.ID != "agent" {
		t.Fatalf("unconfirmed optional observation blocked identity: %v", err)
	}
	if head, err := db.readHead(ctx, key.Tenant); err != nil || head != before {
		t.Fatalf("identity fallback published an optional observation: %v", err)
	}
	db.loseCASReply = true
	if report, err := source.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{}); err != nil || report.Actor.ID != "agent" {
		t.Fatalf("lost observation reply blocked identity: %v", err)
	}
	committed, err := db.readHead(ctx, key.Tenant)
	if err != nil || committed.revision != before.revision+1 {
		t.Fatalf("expected a single committed observation: %v", err)
	}
	if _, err := peer.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{}); err != nil {
		t.Fatal(err)
	}
	replayed, err := db.readHead(ctx, key.Tenant)
	if err != nil || replayed != committed {
		t.Fatalf("identity retry replaced an already recorded observation: %v", err)
	}
}

func TestScyllaIdentityRecoversOnlyConfirmedMetadata(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	presence := storage.RuntimePresence{Machine: "integration-machine", Model: "integration-model"}
	db.failBeforeCAS = true
	if report, err := source.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, presence); !errors.Is(err, ErrCommitUnknown) || report.Actor.ID != "" {
		t.Fatalf("uncommitted metadata was acknowledged: %v", err)
	}
	db.loseCASReply = true
	if report, err := source.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, presence); err != nil || report.Actor.ID != "agent" {
		t.Fatalf("committed metadata reply could not be recovered: %v", err)
	}
	rows, err := peer.ListRuntimeAgents(ctx, key, testOwnerBearer)
	if err != nil || len(rows) != 1 || rows[0].Machine != presence.Machine || rows[0].Model != presence.Model {
		t.Fatalf("peer could not find the confirmed metadata: %+v (%v)", rows, err)
	}
}

func TestScyllaCredentialActivityAllowsReadOnlyIdentityDuringFreeze(t *testing.T) {
	source, db, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	freeze, err := source.BeginTenantWriteFreeze(ctx, key.Tenant, "identity-backup")
	if err != nil {
		t.Fatal(err)
	}
	first, err := db.readHead(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if report, err := source.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{}); err != nil || report.Actor.ID != "agent" {
		t.Fatalf("freeze interrupted read-only identity: %v", err)
	}
	if _, err := source.ReportRuntimeIdentity(ctx, key.Tenant, testAgentBearer, storage.RuntimePresence{Machine: "fixture"}); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("presence mutation did not respect the write freeze: %v", err)
	}
	current, err := db.readHead(ctx, key.Tenant)
	if err != nil || current != first {
		t.Fatalf("frozen tenant received a credential or presence update: %v", err)
	}
	if err := source.EndTenantWriteFreeze(ctx, freeze); err != nil {
		t.Fatal(err)
	}
}

func TestScyllaCredentialActivityDoesNotShortenTheReadLifetime(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-credential-expires-after-identity-read", Channel: storage.CredentialChannelBoth, Lifetime: time.Hour}
	issued, err := source.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	db.leaseNow = issued.Expires.Add(-time.Second)
	if report, err := source.ReportRuntimeIdentity(ctx, key.Tenant, issued.Token, storage.RuntimePresence{}); err != nil || report.Actor.ID != in.AgentID {
		t.Fatalf("still-valid credential could not report identity: %v", err)
	}
	items, err := source.ListRuntimeCredentials(ctx, in, 0)
	if err != nil || len(items) != 2 || items[0].LastUsed != nil {
		t.Fatalf("an expiring credential should stay on the read path: %+v, %v", items, err)
	}
	db.leaseNow = issued.Expires
	_, err = source.ReportRuntimeIdentity(ctx, key.Tenant, issued.Token, storage.RuntimePresence{})
	assertRuntimeFault(t, err, "UNAUTHORIZED")
}

func TestScyllaCredentialActivityKeepsIdentityReadableWhenWriteMarginCloses(t *testing.T) {
	db, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-identity-crosses-the-write-margin", Channel: storage.CredentialChannelBoth, Lifetime: time.Hour}
	issued, err := source.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	before, err := db.readHead(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	outsideMargin := issued.Expires.Add(-leaseClockMargin - time.Millisecond)
	insideMargin := issued.Expires.Add(-leaseClockMargin)
	db.leaseNow = insideMargin
	db.leaseSamples = []time.Time{outsideMargin, outsideMargin, insideMargin}
	if report, err := source.ReportRuntimeIdentity(ctx, key.Tenant, issued.Token, storage.RuntimePresence{}); err != nil || report.Actor.ID != in.AgentID {
		t.Fatalf("optional activity lost its write margin and blocked a valid identity read: %v", err)
	}
	after, err := db.readHead(ctx, key.Tenant)
	if err != nil || after != before {
		t.Fatalf("activity published after the write margin closed: %v", err)
	}
}
