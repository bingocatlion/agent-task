// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/tokenstore"

	"github.com/gin-gonic/gin"
)

type credentialLookupTokenStore struct {
	tokenstore.Store
	active bool
	err    error
}

func (s credentialLookupTokenStore) LookupActiveAPITokenByHash(context.Context, string, time.Time) (domain.APIToken, bool, error) {
	return domain.APIToken{UserID: 7}, s.active, s.err
}

type credentialLookupAccountStore struct {
	accountstore.Store
	found bool
	err   error
}

func (s credentialLookupAccountStore) Identity(id int64) (domain.User, bool, error) {
	return domain.User{ID: id, LoginName: "fixture-writer"}, s.found, s.err
}

func TestFixedExecutionCredentialLookupDistinguishesOutageFromInvalidCredential(t *testing.T) {
	unavailable := errors.New("fixture credential storage is unavailable")
	for _, tc := range []struct {
		name     string
		tokens   credentialLookupTokenStore
		accounts credentialLookupAccountStore
		status   int
	}{
		{name: "token authority unavailable", tokens: credentialLookupTokenStore{err: unavailable}, status: http.StatusServiceUnavailable},
		{name: "valid token account authority unavailable", tokens: credentialLookupTokenStore{active: true}, accounts: credentialLookupAccountStore{err: unavailable}, status: http.StatusServiceUnavailable},
		{name: "unknown or revoked token", status: http.StatusUnauthorized},
		{name: "missing account", tokens: credentialLookupTokenStore{active: true}, status: http.StatusUnauthorized},
		{name: "current credential", tokens: credentialLookupTokenStore{active: true}, accounts: credentialLookupAccountStore{found: true}, status: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := tokenHandlers{deps: &deps{fixedExecution: true, tokenStore: tc.tokens, accountStore: tc.accounts}}
			router := gin.New()
			router.Use(h.userAccessAuth())
			router.POST("/api/runs/dispatch", func(c *gin.Context) { c.Status(http.StatusNoContent) })
			req := httptest.NewRequest(http.MethodPost, "/api/runs/dispatch", nil)
			req.Header.Set("Authorization", "Bearer fixture-token")
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			if response.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", response.Code, tc.status, response.Body.String())
			}
			if challenge := response.Header().Get("WWW-Authenticate"); (challenge != "") != (tc.status == http.StatusUnauthorized) {
				t.Fatalf("credential challenge %q on status %d", challenge, tc.status)
			}
			if tc.status == http.StatusServiceUnavailable {
				var body struct{ Code, Error string }
				if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || body.Code != "credential_lookup_unavailable" || body.Error != "authentication service unavailable" {
					t.Fatalf("unexpected dependency failure response %s: %v", response.Body.String(), err)
				}
			}
		})
	}
}

func TestExecutionCredentialLookupSQLiteOutage(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "credential-lookup-sqlite-test")
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	open := func() *repo.Store {
		t.Helper()
		db, err := repo.OpenSQLite(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(db.Close)
		return db
	}
	db := open()
	if err := db.PutUser(domain.User{StaffID: 701, LoginName: "lookup-writer"}); err != nil {
		t.Fatal(err)
	}
	owner, ok := db.UserByLoginName("lookup-writer")
	if !ok {
		t.Fatal("missing token owner")
	}
	const active = "fixture-active"
	past := time.Now().UTC().Add(-time.Hour)
	for _, tok := range []domain.APIToken{{ID: active}, {ID: "expired", ExpiresAt: &past}, {ID: "revoked", RevokedAt: &past}} {
		sum := sha256.Sum256([]byte(tok.ID))
		tok.TokenHash = hex.EncodeToString(sum[:])
		tok.UserID = owner.ID
		if err := db.PutAPIToken(tok); err != nil {
			t.Fatal(err)
		}
	}
	const read = "/api/runs"
	const write = "/api/runs/dispatch"
	h := tokenHandlers{deps: &deps{repo: db}}
	router := gin.New()
	router.Use(h.userAccessAuth())
	pass := func(c *gin.Context) { c.Status(http.StatusNoContent) }
	router.GET(read, pass)
	router.POST(write, pass)
	router.GET("/api/health", pass)
	check := func(method, path, authorization string, want int) {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set("Authorization", authorization)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != want || (rec.Header().Get("WWW-Authenticate") != "") != (want == http.StatusUnauthorized) {
			t.Fatalf("%s %s: status=%d want=%d challenge=%q body=%s", method, path, rec.Code, want, rec.Header().Get("WWW-Authenticate"), rec.Body)
		}
		if want == http.StatusServiceUnavailable {
			var body map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || len(body) != 2 || body["code"] != "credential_lookup_unavailable" || body["error"] != "authentication service unavailable" {
				t.Fatalf("dependency error exposed details: %s", rec.Body)
			}
		}
	}
	for _, raw := range []string{"unknown", "expired", "revoked"} {
		check(http.MethodGet, read, "Bearer "+raw, 401)
	}
	check(http.MethodGet, read, "Bearer "+active, 204)
	db.Close()
	check(http.MethodGet, read, "Bearer "+active, 503)
	check(http.MethodPost, write, "Bearer "+active, 503)
	if rec := doJSONAsUser(t, router, owner, http.MethodGet, read, ""); rec.Code != 503 || rec.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("signed cookie account lookup: %d %s", rec.Code, rec.Body)
	}
	for _, header := range []string{"", "Basic invalid", "Bearer", "Bearer not a token", "Bearer invalid!"} {
		check(http.MethodGet, read, header, 401)
	}
	check(http.MethodGet, "/api/health", "Bearer "+active, 204)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "false")
	check(http.MethodGet, read, "Bearer "+active, 204)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	h.repo = open()
	check(http.MethodGet, read, "Bearer "+active, 204)
	check(http.MethodPost, write, "Bearer "+active, 204)
	check(http.MethodGet, read, "Bearer unknown", 401)
}
