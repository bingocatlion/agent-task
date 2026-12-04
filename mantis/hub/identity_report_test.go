// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestSQLiteIdentityReportUsesWALWithinObservationInterval(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 3, 14, 0, 0, 0, time.UTC)
	file := filepath.Join(t.TempDir(), "identity.sqlite")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		store, err := Open(file, Options{Now: func() time.Time { return now }})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer := open()
	check(writer.Init(ctx))
	peer := open()
	owner := Actor{ID: "owner", Owner: true}
	_, err := writer.CreateProject(ctx, owner, Project{ID: "demo"})
	check(err)
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "WAL observer"})
	check(err)
	actor, err := peer.Authenticate(ctx, issued.Token, "")
	check(err)
	_, err = peer.ReportIdentity(ctx, actor, PresenceInput{})
	check(err)
	initial := now

	inFlight, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = inFlight.Rollback() }()
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	report, err := peer.ReportIdentity(readCtx, actor, PresenceInput{})
	cancel()
	if err != nil || report.ID != actor.ID {
		t.Fatalf("recent identity observation must read without the writer lock: %v", err)
	}
	check(inFlight.Rollback())
	readObservation := func() int64 {
		t.Helper()
		var at int64
		check(writer.db.QueryRowContext(ctx, "SELECT last_used FROM agent_credentials WHERE token_hash=?", actor.credentialHash).Scan(&at))
		return at
	}
	if got := readObservation(); got != initial.UnixMilli() {
		t.Fatalf("identity report rewrote a recent observation: %d", got)
	}
	now = now.Add(storage.AgentCredentialObservationInterval)
	_, err = peer.ReportIdentity(ctx, actor, PresenceInput{})
	check(err)
	if got := readObservation(); got != now.UnixMilli() {
		t.Fatalf("observation did not advance at the interval boundary: %d", got)
	}
}
