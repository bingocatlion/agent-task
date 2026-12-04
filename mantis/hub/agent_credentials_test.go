// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestSQLiteCredentialGenerationsAcrossTwoHubs(t *testing.T) {
	ctx := t.Context()
	const ownerToken = "isolated-sqlite-credential-test-owner"
	var clock atomic.Int64
	clock.Store(time.Now().UnixMilli())
	file := filepath.Join(t.TempDir(), "credentials.sqlite")
	open := func() (*Store, http.Handler) {
		t.Helper()
		s, err := Open(file, Options{Now: func() time.Time { return time.UnixMilli(clock.Load()).UTC() }})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		if err := s.Init(ctx); err != nil {
			t.Fatal(err)
		}
		handler, err := NewHandler(s, ownerToken)
		if err != nil {
			t.Fatal(err)
		}
		return s, handler
	}
	a, first := open()
	b, peer := open()
	owner, err := a.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	agent, err := a.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Credential test", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	firstObservation := clock.Load()
	if _, err := a.Authenticate(ctx, agent.Token, ownerToken); err != nil {
		t.Fatal(err)
	}
	sharedWriter, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sharedWriter.Rollback() }()
	short, cancel := context.WithTimeout(ctx, time.Second)
	_, err = b.Authenticate(short, agent.Token, ownerToken)
	cancel()
	if err != nil {
		t.Fatalf("recent credential observation blocked behind the shared writer: %v", err)
	}
	if err := sharedWriter.Rollback(); err != nil {
		t.Fatal(err)
	}
	lastObservation := clock.Add(storage.AgentCredentialObservationInterval.Milliseconds())
	if _, err := b.Authenticate(ctx, agent.Token, ownerToken); err != nil {
		t.Fatal(err)
	}
	var used int64
	if err := b.db.QueryRowContext(ctx, `SELECT last_used FROM agents WHERE id=?`, agent.ID).Scan(&used); err != nil ||
		used != lastObservation || used <= firstObservation {
		t.Fatalf("activity did not advance at the observation boundary: %d %v", used, err)
	}
	path := "/agents/" + agent.ID
	if _, err := a.CreateRuleSet(ctx, owner, RuleSetInput{Slug: "reviewed", Name: "Reviewed rules"}); err != nil {
		t.Fatal(err)
	}
	enabled, version := true, int64(0)
	if _, err := a.PutRuleGrant(ctx, owner, RuleGrantInput{
		RuleGrantActor: RuleGrantActor{Project: "demo", AgentID: agent.ID},
		Resource:       ruleSetResource, ResourceID: "reviewed", Action: editRuleDraft,
		Channel: accessMCP, Enabled: &enabled, ExpectedVersion: &version,
	}); err != nil {
		t.Fatal(err)
	}
	type issued struct {
		IssuedAgent
		TokenID           string     `json:"token_id"`
		Generation        int64      `json:"generation"`
		PreviousExpiresAt *time.Time `json:"previous_expires_at"`
	}
	execute := func(handler http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, method, APIPrefix+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		return recorder
	}
	expect := func(handler http.Handler, method, path, token, body string, status int, out any) {
		t.Helper()
		reply := execute(handler, method, path, token, body)
		if reply.Code != status {
			t.Fatalf("%s %s returned %d, want %d", method, path, reply.Code, status)
		}
		if out != nil {
			if err := json.Unmarshal(reply.Body.Bytes(), out); err != nil {
				t.Fatal(err)
			}
		}
	}
	var initial issued
	expect(first, http.MethodPost, path+"/credentials/rotate", ownerToken, `{"lifetime_seconds":600}`, 200, &initial)
	if initial.ID != agent.ID || initial.Generation != 2 || initial.Expires.UnixMilli() != clock.Load()+600_000 {
		t.Fatal("initial rotation failed to preserve identity or apply the requested lifetime")
	}
	expect(peer, http.MethodGet, "/whoami", agent.Token, "", 401, nil)
	expect(first, http.MethodPost, path+"/credentials/rotate", initial.Token, `{}`, 403, nil)
	var overlap issued
	expect(peer, http.MethodPost, path+"/credentials/rotate", ownerToken, `{"grace_seconds":3,"lifetime_seconds":60}`, 200, &overlap)
	if overlap.Generation != 3 || overlap.PreviousExpiresAt == nil || overlap.PreviousExpiresAt.UnixMilli() != clock.Load()+3000 {
		t.Fatal("grace was not bounded to three seconds")
	}
	expect(first, http.MethodGet, "/whoami", initial.Token, "", 200, nil)
	expect(first, http.MethodGet, "/whoami", overlap.Token, "", 200, nil)
	previousActor, err := b.Authenticate(ctx, initial.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if draft, _, err := b.discoverRuleGrants(ctx, previousActor); err != nil || draft {
		t.Fatalf("grace predecessor kept a delegated rule grant: %t %v", draft, err)
	}
	currentActor, err := b.Authenticate(ctx, overlap.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if draft, _, err := b.discoverRuleGrants(ctx, currentActor); err != nil || !draft {
		t.Fatalf("new credential lost its delegated rule grant: %t %v", draft, err)
	}
	var renewable issued
	expect(first, http.MethodPost, path+"/credentials/renew", ownerToken, `{"lifetime_seconds":3600}`, 200, &renewable)
	if renewable.Token != "" || renewable.Generation != overlap.Generation || renewable.TokenID != overlap.TokenID ||
		renewable.Expires.UnixMilli() != clock.Load()+3_600_000 {
		t.Fatal("renewal must extend the same latest generation")
	}
	expect(peer, http.MethodPost, path+"/credentials/renew", ownerToken, `{"lifetime_seconds":60}`, 400, nil)
	audit, err := a.Events(ctx, owner, "demo", 0)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(peer)
	t.Cleanup(server.Close)
	reader, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+APIPrefix+"/projects/demo/events/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	reader.Header.Set("Authorization", "Bearer "+initial.Token)
	reader.Header.Set("Last-Event-ID", strconv.FormatInt(audit.Next, 10))
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(reader)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	stream := bufio.NewReader(resp.Body)
	line, err := stream.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, ": connected") {
		t.Fatalf("expected active SSE stream: %v", err)
	}
	if _, err := stream.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	clock.Add(3000)
	if _, err := stream.ReadString('\n'); !errors.Is(err, io.EOF) {
		t.Fatalf("expired credential stream must close, got %v", err)
	}
	expect(peer, http.MethodGet, "/whoami", initial.Token, "", 401, nil)
	if _, err := b.ReportIdentity(ctx, previousActor, PresenceInput{}); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("stale Actor bypassed transaction recheck: %v", err)
	}
	expect(first, http.MethodGet, "/whoami", overlap.Token, "", 200, nil)

	responses := make(chan *httptest.ResponseRecorder, 2)
	for _, handler := range []http.Handler{first, peer} {
		go func() {
			responses <- execute(handler, http.MethodPost, path+"/credentials/rotate", ownerToken, `{"grace_seconds":10}`)
		}()
	}
	rotations := map[int64]string{}
	for range 2 {
		reply := <-responses
		var next issued
		if reply.Code != 200 || json.Unmarshal(reply.Body.Bytes(), &next) != nil ||
			(next.Generation != 4 && next.Generation != 5) {
			t.Fatalf("concurrent rotation returned HTTP %d, generation %d", reply.Code, next.Generation)
		}
		rotations[next.Generation] = next.Token
	}
	if len(rotations) != 2 {
		t.Fatal("concurrent rotations shared a generation")
	}
	for _, token := range rotations {
		expect(first, http.MethodGet, "/whoami", token, "", 200, nil)
	}
	expect(peer, http.MethodGet, "/whoami", overlap.Token, "", 401, nil)
	if _, err := a.db.ExecContext(ctx, `CREATE TRIGGER fail_credential_audit BEFORE INSERT ON events
		WHEN NEW.kind='agent_credential_rotated' BEGIN SELECT RAISE(ABORT,'credential audit interrupted'); END`); err != nil {
		t.Fatal(err)
	}
	expect(first, http.MethodPost, path+"/credentials/rotate", ownerToken, "{}", 500, nil)
	for _, token := range rotations {
		expect(peer, http.MethodGet, "/whoami", token, "", 200, nil)
	}
	if _, err := a.db.ExecContext(ctx, "DROP TRIGGER fail_credential_audit"); err != nil {
		t.Fatal(err)
	}
	expect(first, http.MethodDelete, path, ownerToken, "", 200, nil)
	for _, token := range rotations {
		expect(peer, http.MethodGet, "/whoami", token, "", 401, nil)
	}
	expect(peer, http.MethodPost, path+"/credentials/renew", ownerToken, `{}`, 409, nil)
	expect(first, http.MethodDelete, path, ownerToken, "", 200, nil)
	audit, err = a.Events(ctx, owner, "demo", 0)
	if err != nil {
		t.Fatal(err)
	}
	var revoked int
	for _, item := range audit.Items {
		if item.Actor == agent.ID && item.Kind == "agent_revoked" {
			revoked++
		}
	}
	if revoked != 1 {
		t.Fatalf("expected one revocation audit, found %d", revoked)
	}
}

func TestSQLiteCredentialMigrationFromSQL37(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "sql37.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	before, err := store.applyMigrations(ctx, scripts[:37])
	if err != nil {
		t.Fatal(err)
	}
	const ownerToken = "sqlite-credential-sql37-migration-owner"
	owner := Actor{ID: "owner", Owner: true}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	active, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Original reviewer"})
	if err != nil {
		t.Fatal(err)
	}
	disabled, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Disabled worker"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, "UPDATE agents SET revoked=? WHERE id=?", time.Now().UnixMilli(), disabled.ID); err != nil {
		t.Fatal(err)
	}
	after, err := store.Migrate(ctx)
	if err != nil || after.Version < 38 || len(after.History) < 38 || !slices.Equal(before.History, after.History[:37]) {
		t.Fatalf("SQL038 changed previous migration history: version %d, error %v", after.Version, err)
	}
	if actor, err := store.Authenticate(ctx, active.Token, ownerToken); err != nil || actor.ID != active.ID {
		t.Fatalf("active SQL37 credential was lost: %v", err)
	}
	if _, err := store.Authenticate(ctx, disabled.Token, ownerToken); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("revoked SQL37 credential was revived: %v", err)
	}
	legacyToken := randomID("mt_")
	if _, err := store.db.ExecContext(ctx, `UPDATE agents SET token_hash=?,expires=?,revoked=NULL, last_used=NULL WHERE id=?`,
		hash(legacyToken), time.Now().Add(time.Hour).UnixMilli(), active.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Authenticate(ctx, active.Token, ownerToken); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("legacy immediate rotation left the old credential valid: %v", err)
	}
	if actor, err := store.Authenticate(ctx, legacyToken, ownerToken); err != nil || actor.ID != active.ID {
		t.Fatalf("legacy immediate rotation did not publish the replacement: %v", err)
	}
	status, err := store.RenewCredentials(ctx, owner, active.ID, RenewCredentialInput{})
	if err != nil || status.Generation != 2 || status.TokenID == "" || status.Token != "" {
		t.Fatalf("legacy projection failed to advance its generation: %v", err)
	}
	reactivated, err := store.RotateCredentials(ctx, owner, disabled.ID, RotateCredentialInput{GraceSeconds: 10})
	if err != nil || reactivated.Generation != 2 || reactivated.PreviousExpiresAt != nil {
		t.Fatalf("rotation of a disabled Agent opened a grace period: %v", err)
	}
	if _, err := store.Authenticate(ctx, disabled.Token, ownerToken); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("disabled Agent rotation revived the old token: %v", err)
	}
}
