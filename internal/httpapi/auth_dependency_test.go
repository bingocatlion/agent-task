// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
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
