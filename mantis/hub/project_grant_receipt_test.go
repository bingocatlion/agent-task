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

	"mantis.local/mantis/hub/storage"
)

func TestProjectGrantReplaysTheOriginalRevisionWithoutRestoringAccess(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	open := func() *Store {
		t.Helper()
		s, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	writer := open()
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	for _, project := range []string{"home", "secondary"} {
		if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
			t.Fatal(err)
		}
	}
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: "home", Name: "Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	request := func(ctx context.Context, s *Store, actor Actor, method, body string) (storage.AgentProjectGrant, error) {
		r := httptest.NewRequestWithContext(ctx, method, "/", strings.NewReader(body))
		r.SetPathValue("id", agent.ID)
		r.SetPathValue("project", "secondary")
		return writeProjectGrant(ctx, s, actor, r)
	}
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: cancel})
	t.Cleanup(func() { _ = faultDB.Close() })
	failed := *writer
	failed.db = faultDB
	const initial = `{"scope":"write","expected_version":0,"request_id":"enable-original"}`
	if _, err := request(interrupted, &failed, owner, http.MethodPut, initial); PublicFault(err).Code != "COMMIT_UNKNOWN" || interrupted.Err() == nil {
		t.Fatalf("expected a replayable unknown commit, got %v", err)
	}
	peer := open()
	active, err := request(ctx, peer, owner, http.MethodPut, initial)
	if err != nil || !active.Enabled || active.Version != 1 {
		t.Fatalf("original project grant was not recovered: %+v (%v)", active, err)
	}
	credential, err := peer.IssueCredential(ctx, owner, agent.ID, IssueCredentialInput{Project: "secondary", Label: "Secondary work"})
	if err != nil {
		t.Fatal(err)
	}
	const revoke = `{"expected_version":1,"request_id":"disable-original"}`
	if _, err := writer.db.ExecContext(ctx, `CREATE TRIGGER fail_grant_receipt BEFORE INSERT ON command_receipts
		WHEN NEW.request_id='disable-original' BEGIN SELECT RAISE(ABORT, 'injected grant receipt failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := request(ctx, writer, owner, http.MethodDelete, revoke); err == nil || !strings.Contains(err.Error(), "injected grant receipt failure") {
		t.Fatalf("revocation did not abort at receipt insertion: %v", err)
	}
	if _, err := peer.Authenticate(ctx, credential.Token, ""); err != nil {
		t.Fatalf("failed revocation invalidated the credential: %v", err)
	}
	if _, err := writer.db.ExecContext(ctx, "DROP TRIGGER fail_grant_receipt"); err != nil {
		t.Fatal(err)
	}
	revoked, err := request(ctx, writer, owner, http.MethodDelete, revoke)
	if err != nil || revoked.Enabled || revoked.Version != 2 {
		t.Fatalf("grant did not revoke: %+v (%v)", revoked, err)
	}
	if got, err := request(ctx, peer, owner, http.MethodDelete, revoke); err != nil || got != revoked {
		t.Fatalf("disable replay changed the original result: %+v (%v)", got, err)
	}
	if got, err := request(ctx, peer, owner, http.MethodPut, initial); err != nil || got != active {
		t.Fatalf("enable replay did not return the original revision: %+v (%v)", got, err)
	}
	if _, err := peer.Authenticate(ctx, credential.Token, ""); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("enable replay restored revoked credentials: %v", err)
	}
	for _, changed := range []string{
		`{"scope":"read","expected_version":0,"request_id":"enable-original"}`,
		`{"scope":"write","expected_version":2,"request_id":"enable-original"}`,
	} {
		if _, err := request(ctx, peer, owner, http.MethodPut, changed); PublicFault(err).Code != "CONFLICT" {
			t.Fatalf("same request ID accepted a different grant operation: %v", err)
		}
	}
	if _, err := request(ctx, peer, Actor{ID: agent.ID, Project: "secondary", Scope: "admin"}, http.MethodPut, initial); PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("non-Owner could read grant receipts: %v", err)
	}
	var receipts, updates, revokedEvents int
	err = peer.db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM command_receipts WHERE project='secondary' AND kind='agent-project-grant'),
		(SELECT count(*) FROM events WHERE project='secondary' AND kind='agent_project_grant_updated'),
		(SELECT count(*) FROM events WHERE project='secondary' AND kind='agent_project_grant_revoked')`).Scan(&receipts, &updates, &revokedEvents)
	if err != nil || receipts != 2 || updates != 1 || revokedEvents != 1 {
		t.Fatalf("expected two receipts and one event per mutation: %d, %d, %d (%v)", receipts, updates, revokedEvents, err)
	}
}
