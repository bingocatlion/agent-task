// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"mantis.local/mantis/hub"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConsoleRegistrationScopeAndReplay(t *testing.T) {
	dir := t.TempDir()
	store, e := hub.Open(filepath.Join(dir, "hub.db"), hub.Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	if e = store.Init(t.Context()); e != nil {
		t.Fatal(e)
	}
	owner := rand.Text() + rand.Text()
	actor, e := store.Authenticate(t.Context(), owner, owner)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = store.CreateProject(t.Context(), actor, hub.Project{ID: "demo"}); e != nil {
		t.Fatal(e)
	}
	key := rand.Text() + rand.Text()
	file := filepath.Join(dir, "accounts")
	body, _ := json.Marshal([]consoleAccount{{"alice", "demo", fmt.Sprintf("%x", sha256.Sum256([]byte(key)))}})
	if e = os.WriteFile(file, body, 0600); e != nil {
		t.Fatal(e)
	}
	handler, e := consoleRegistrationHandler(store, owner, file, http.NotFoundHandler())
	if e != nil {
		t.Fatal(e)
	}
	register := func(token, nonce string, status int) hub.IssuedAgent {
		t.Helper()
		req := httptest.NewRequest("POST", hub.APIPrefix+"/console/sessions", strings.NewReader(fmt.Sprintf(`{"nonce":%q}`, nonce)))
		req.Header.Set("Authorization", "Bearer "+token)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != status {
			t.Fatalf("registration status %d, want %d", res.Code, status)
		}
		var out hub.IssuedAgent
		if status == 200 {
			if e := json.NewDecoder(res.Body).Decode(&out); e != nil {
				t.Fatal(e)
			}
		}
		return out
	}
	nonce := rand.Text()
	register("wrong", nonce, 401)
	register(key, "short", 400)
	first := register(key, nonce, 200)
	again := register(key, nonce, 200)
	other := register(key, rand.Text(), 200)
	if first.ID == "" || first.Token == "" || first.Token != again.Token || first.ID != again.ID || first.ID == other.ID || first.Scope != "write" || first.Owner || first.Project != "demo" {
		t.Fatal("unexpected session identity, scope or replay")
	}
	if _, e = store.Authenticate(t.Context(), key, owner); e == nil {
		t.Fatal("bootstrap credential received task access")
	}
}

func TestConsoleChildrenShareTheirRootIdentity(t *testing.T) {
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.db"), hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := t.Context()
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	key := rand.Text() + rand.Text()
	owner, err := store.Authenticate(ctx, key, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"parent", "first", "second"} {
		_, err = store.RegisterInstance(ctx, owner, hub.AgentInput{Project: "demo", Name: name, RequestID: "register-" + name}, hub.InstanceRegistration{OwnerUserID: "member", SessionID: "session", Source: "platform", DefinitionID: "role"})
		if err != nil {
			t.Fatal(err)
		}
	}
	rows, err := store.Agents(ctx, owner, "demo")
	if err != nil {
		t.Fatal(err)
	}
	var parent string
	for _, row := range rows {
		if row.Name == "parent" {
			parent = row.ID
		}
	}
	if len(rows) != 3 || parent == "" {
		t.Fatal("missing instances")
	}
	for _, row := range rows {
		if row.Instance.OwnerUserID != "member" || row.Instance.Source != "platform" || (row.ID != parent && row.Instance.ParentAgentID != parent) {
			t.Fatal("instance grouping mismatch")
		}
	}
}
