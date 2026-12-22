// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

func TestManagedConsoleBridgeIssuesOnceAndIsolatesAccounts(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	bridge := rand.Text() + rand.Text()
	keyFile := filepath.Join(t.TempDir(), "console-key")
	requireNoError(t, os.WriteFile(keyFile, []byte(bridge), 0600))
	reusedKey := filepath.Join(t.TempDir(), "reused-console-key")
	requireNoError(t, os.WriteFile(reusedKey, []byte(f.token), 0600))
	if _, err := hub.WithManagedConsolePortal(ctx, f.store, dispatchOwner, reusedKey, f.server); err == nil {
		t.Fatal("an existing task credential was accepted as the bridge key")
	}
	handler, err := hub.WithManagedConsolePortal(ctx, f.store, dispatchOwner, keyFile, f.server)
	requireNoError(t, err)
	type session struct {
		ID, Project, State string
		ExpiresAt          time.Time `json:"expires_at"`
	}
	type issuance struct {
		Session session
		Token   string
	}
	type page struct{ Sessions []session }
	const sessions = "/console/portal/sessions"
	request := func(method, route, bearer, key string, body any, expected int, out any) {
		t.Helper()
		data, err := json.Marshal(body)
		requireNoError(t, err)
		req := httptest.NewRequest(method, hub.APIPrefix+route, bytes.NewReader(data))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+bearer)
		if key != "" {
			req.Header.Set("X-Mantis-Console-Bridge", key)
		}
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, req)
		if reply.Code != expected {
			t.Fatalf("%s %s received %d, want %d", method, route, reply.Code, expected)
		}
		if out != nil {
			requireNoError(t, json.Unmarshal(reply.Body.Bytes(), out))
		}
	}
	issueBody := func(account int64, requestID string) map[string]any {
		return map[string]any{"project": "demo", "execution_user_id": account, "request_id": requestID}
	}
	listBody := func(account int64) map[string]any {
		return map[string]any{"project": "demo", "execution_user_id": account}
	}
	revokeBody := func(account int64, instance string) map[string]any {
		return map[string]any{"project": "demo", "execution_user_id": account, "instance_id": instance}
	}
	projectWriter := f.token
	request(http.MethodPost, sessions, projectWriter, "", issueBody(101, "missing-proof"), http.StatusUnauthorized, nil)
	request(http.MethodPost, sessions, projectWriter, "forged", issueBody(101, "wrong-proof"), http.StatusUnauthorized, nil)
	request(http.MethodPost, sessions, dispatchOwner, bridge, issueBody(101, "owner-denied"), http.StatusForbidden, nil)
	request(http.MethodGet, "/whoami", bridge, "", nil, http.StatusUnauthorized, nil)

	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	reader, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Portal reader", Scope: "read"})
	requireNoError(t, err)
	request(http.MethodPost, sessions, reader.Token, bridge, issueBody(101, "reader-denied"), http.StatusForbidden, nil)
	sponsor, err := f.store.Authenticate(ctx, projectWriter, dispatchOwner)
	requireNoError(t, err)
	baseBoard, err := f.store.SnapshotProject(ctx, owner, "demo")
	requireNoError(t, err)
	if len(baseBoard.Tasks) == 0 {
		t.Fatal("fixture needs a task")
	}
	exact, err := f.store.IssueCredential(ctx, owner, sponsor.ID, hub.IssueCredentialInput{Label: "Only one task",
		Permissions: []storage.CredentialPermission{{Resource: "task", ResourceID: baseBoard.Tasks[0].ID, Action: "read", Channel: "both"}}})
	requireNoError(t, err)
	request(http.MethodPost, sessions, exact.Token, bridge, issueBody(101, "exact-writer-denied"), http.StatusForbidden, nil)
	wrongProject := issueBody(101, "wrong-project")
	wrongProject["project"] = "another"
	request(http.MethodPost, sessions, projectWriter, bridge, wrongProject, http.StatusForbidden, nil)

	var first, other, replay issuance
	request(http.MethodPost, sessions, projectWriter, bridge, issueBody(101, "same-browser-request"), http.StatusOK, &first)
	request(http.MethodPost, sessions, projectWriter, bridge, issueBody(202, "same-browser-request"), http.StatusOK, &other)
	request(http.MethodPost, sessions, projectWriter, bridge, issueBody(101, "same-browser-request"), http.StatusOK, &replay)
	if first.Token == "" || other.Token == "" || first.Session.ID == other.Session.ID ||
		replay.Session != first.Session || replay.Token != "" {
		t.Fatal("issuance was not one-time or shared credentials collapsed account ownership")
	}
	if first.Session.ExpiresAt.Sub(time.UnixMilli(f.now.Load())) != 8*time.Hour {
		t.Fatal("unexpected session expiry")
	}
	changed := issueBody(101, "same-browser-request")
	changed["session"] = "different-group"
	request(http.MethodPost, sessions, projectWriter, bridge, changed, http.StatusConflict, nil)
	request(http.MethodPost, sessions, first.Token, bridge, issueBody(101, "delegate-session"), http.StatusForbidden, nil)

	for _, side := range []struct {
		account int64
		id      string
	}{{101, first.Session.ID}, {202, other.Session.ID}} {
		var list page
		request(http.MethodPost, sessions+"/list", projectWriter, bridge, listBody(side.account), http.StatusOK, &list)
		if len(list.Sessions) != 1 || list.Sessions[0].ID != side.id || list.Sessions[0].State != "active" {
			t.Fatal("account cannot recover its own orphaned issue metadata")
		}
	}
	request(http.MethodPost, sessions+"/revoke", projectWriter, bridge, revokeBody(202, first.Session.ID), http.StatusNotFound, nil)
	request(http.MethodGet, "/whoami", first.Token, "", nil, http.StatusOK, nil)
	for range 2 {
		var revoked session
		request(http.MethodPost, sessions+"/revoke", projectWriter, bridge, revokeBody(101, first.Session.ID), http.StatusOK, &revoked)
		if revoked.State != "revoked" {
			t.Fatal("managed revocation did not persist")
		}
	}
	request(http.MethodGet, "/whoami", first.Token, "", nil, http.StatusUnauthorized, nil)
	request(http.MethodGet, "/whoami", other.Token, "", nil, http.StatusOK, nil)
	request(http.MethodPost, sessions, projectWriter, bridge, issueBody(101, "retry-replacement"), http.StatusOK, &first)
	if first.Token == "" || first.Session.State != "active" {
		t.Fatal("fresh issuance after resolving an ambiguous issue did not work")
	}

	f.now.Add((8 * time.Hour).Milliseconds())
	request(http.MethodGet, "/whoami", other.Token, "", nil, http.StatusUnauthorized, nil)
	var list page
	request(http.MethodPost, sessions+"/list", projectWriter, bridge, listBody(202), http.StatusOK, &list)
	if len(list.Sessions) != 1 || list.Sessions[0].State != "expired" {
		t.Fatal("expired sessions did not stay discoverable as history")
	}

	var beforeGrantEdit issuance
	request(http.MethodPost, sessions, projectWriter, bridge, issueBody(101, "grant-version-fence"), http.StatusOK, &beforeGrantEdit)
	grantPath := "/agents/" + sponsor.ID + "/project-grants/demo"
	var changedGrant, restoredGrant storage.AgentProjectGrant
	request(http.MethodPut, grantPath, dispatchOwner, "", map[string]any{"scope": "read", "expected_version": 1}, http.StatusOK, &changedGrant)
	request(http.MethodGet, "/whoami", beforeGrantEdit.Token, "", nil, http.StatusUnauthorized, nil)
	request(http.MethodPut, grantPath, dispatchOwner, "", map[string]any{
		"scope": "write", "expected_version": changedGrant.Version,
	}, http.StatusOK, &restoredGrant)
	request(http.MethodGet, "/whoami", beforeGrantEdit.Token, "", nil, http.StatusUnauthorized, nil)

	var live issuance
	request(http.MethodPost, sessions, projectWriter, bridge, issueBody(101, "sponsor-revocation"), http.StatusOK, &live)
	stale, err := f.store.Authenticate(ctx, live.Token, dispatchOwner)
	requireNoError(t, err)
	independent, err := f.store.IssueCredential(ctx, owner, live.Session.ID, hub.IssueCredentialInput{Label: "Must inherit console fence"})
	requireNoError(t, err)
	request(http.MethodGet, "/whoami", live.Token, "", nil, http.StatusOK, nil)
	requireNoError(t, f.store.RevokeAgent(ctx, owner, sponsor.ID))
	request(http.MethodGet, "/whoami", live.Token, "", nil, http.StatusUnauthorized, nil)
	request(http.MethodGet, "/whoami", independent.Token, "", nil, http.StatusUnauthorized, nil)
	if _, err := f.store.CreateTask(ctx, stale, hub.CreateTaskInput{Project: "demo", RequestID: "issued-before-sponsor-revoke",
		TaskDraft: hub.TaskDraft{Title: "Must not commit"}}); hub.PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("a stale authenticated actor reached task mutation after sponsor revocation: %v", err)
	}
}
