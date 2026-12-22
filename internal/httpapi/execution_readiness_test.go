// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestExecutionReadinessFencesRequestsWithStorageUnavailable(t *testing.T) {
	ready, calls := false, 0
	router := gin.New()
	router.Use(executionRequestTiming(time.Now, true), requireExecutionReady(func() bool { return ready }))
	serve := func(c *gin.Context) {
		calls++
		c.Status(http.StatusNoContent)
	}
	router.GET("/api/runs/by-dispatch-key/:key", serve)
	router.POST("/api/runs/dispatch", serve)
	router.GET("/api/health", serve)
	for _, request := range []struct{ method, path string }{
		{http.MethodGet, "/api/runs/by-dispatch-key/test-key"},
		{http.MethodPost, "/api/runs/dispatch"},
		{http.MethodGet, "/api/health"},
	} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(request.method, request.path, nil))
		if response.Code != http.StatusServiceUnavailable || response.Header().Get("WWW-Authenticate") != "" {
			t.Fatalf("fenced %s %s: status=%d headers=%v", request.method, request.path, response.Code, response.Header())
		}
		var body map[string]string
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || len(body) != 2 ||
			body["error"] != "authentication service unavailable" || body["code"] != "credential_lookup_unavailable" {
			t.Fatalf("unexpected storage outage body: %s (%v)", response.Body.String(), err)
		}
		if request.path != "/api/health" && response.Header().Get("Server-Timing") == "" {
			t.Fatal("storage outage response lost execution timing")
		}
	}
	if calls != 0 {
		t.Fatalf("fenced requests reached %d handlers", calls)
	}
	ready = true
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/api/runs/dispatch", nil))
	if response.Code != http.StatusNoContent || calls != 1 {
		t.Fatalf("recovered dispatch: status=%d calls=%d", response.Code, calls)
	}
}
