// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"mantis.local/mantis/hub/storage"
)

type delayedCapacityBody struct{ *strings.Reader }

func (r delayedCapacityBody) Read(p []byte) (int, error) {
	if r.Len() != 0 {
		time.Sleep(135 * time.Millisecond)
	}
	return r.Reader.Read(p)
}

type measuredCapacityJSON struct{}

func (measuredCapacityJSON) MarshalJSON() ([]byte, error) {
	time.Sleep(7 * time.Millisecond)
	return []byte(`{"message":"<ok>"}`), nil
}

type delayedCapacityResponse struct{ *httptest.ResponseRecorder }

func (w delayedCapacityResponse) Write(p []byte) (int, error) {
	time.Sleep(40 * time.Millisecond)
	return w.ResponseRecorder.Write(p)
}

func TestLeaseWriteTimingSeparatesBodyTransferAndIncludesJSONEncoding(t *testing.T) {
	t.Setenv("MANTIS_HUB_LEASE_WRITE_TIMING", "1")
	synctest.Test(t, func(t *testing.T) {
		handler := withHubActor(accessREST, action(func(_ context.Context, _ Actor, _ empty) (measuredCapacityJSON, error) {
			time.Sleep(9 * time.Millisecond)
			return measuredCapacityJSON{}, nil
		}), func(_ context.Context, _ string) (Actor, error) {
			time.Sleep(4 * time.Millisecond)
			return Actor{ID: "worker"}, nil
		})
		req := httptest.NewRequest(http.MethodPost, APIPrefix+"/tasks/handoff", delayedCapacityBody{strings.NewReader("{}")})
		req.Header.Set("Authorization", "Bearer timing-fixture")
		result := httptest.NewRecorder()
		start := time.Now()
		handler.ServeHTTP(delayedCapacityResponse{result}, req)
		if got := time.Since(start); got != 195*time.Millisecond {
			t.Fatalf("total request time = %s, want 195ms", got)
		}
		if result.Code != http.StatusOK || result.Body.String() != "{\"message\":\"\\u003cok\\u003e\"}\n" {
			t.Fatalf("unexpected HTTP response: %d %q", result.Code, result.Body.String())
		}
		want := "hub_system;dur=20.000,hub_auth;dur=4.000,hub_request_body_read;dur=135.000,hub_response_encode;dur=7.000"
		if got := strings.Join(result.Result().Header.Values("Server-Timing"), ","); got != want {
			t.Fatalf("Server-Timing = %q, want %q", got, want)
		}
	})
}

func TestPostgresPoolTimingCoversAuthenticationAndSelectedWrites(t *testing.T) {
	t.Setenv("MANTIS_HUB_LEASE_WRITE_TIMING", "1")
	for _, tc := range []struct {
		name, path, setting, want string
	}{
		{"enabled", "/tasks/claim", "1", "pg_pool_acquire;dur=3.000;desc=2"},
		{"disabled", "/tasks/claim", "0", ""},
		{"other_route", "/tasks/create", "1", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MANTIS_HUB_POSTGRES_POOL_TIMING", tc.setting)
			record := func(ctx context.Context, elapsed time.Duration) {
				if timing := storage.PostgresPoolTimingFrom(ctx); timing != nil {
					timing.Record(elapsed)
				}
			}
			handler := withHubActor(accessREST, readResponse(func(ctx context.Context, _ Actor, _ *http.Request) (empty, error) {
				record(ctx, 2*time.Millisecond)
				return empty{}, nil
			}), func(ctx context.Context, _ string) (Actor, error) {
				record(ctx, time.Millisecond)
				return Actor{ID: "worker"}, nil
			})
			request := httptest.NewRequest(http.MethodPost, APIPrefix+tc.path, nil)
			request.Header.Set("Authorization", "Bearer timing-fixture")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			var pool string
			for _, timing := range response.Header().Values("Server-Timing") {
				if strings.HasPrefix(timing, "pg_pool_acquire;") {
					pool = timing
				}
			}
			if response.Code != http.StatusOK || pool != tc.want {
				t.Fatalf("status %d, pool timing %q, want HTTP 200 and %q", response.Code, pool, tc.want)
			}
		})
	}
}

func TestRequestGuard_IPAndTokenBudgetsAreIndependent(t *testing.T) {
	policy := DefaultRequestPolicy()
	policy.IP = RequestQuota{Rate: 1, Burst: 2, Concurrent: 2, Streams: 2}
	policy.Token = RequestQuota{Rate: 1, Burst: 1, Concurrent: 1, Streams: 1}
	guard, err := NewRequestGuard(policy)
	if err != nil {
		t.Fatal(err)
	}
	now := guard.now()
	guard.now = func() time.Time { return now }
	work := withHubActor(accessREST, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), func(_ context.Context, token string) (Actor, error) {
		return Actor{ID: token}, nil
	})
	handler := guard.Wrap(work)
	for _, step := range []struct {
		ip, token string
		status    int
	}{
		{"192.0.2.1:4001", "credential-one", 204},
		{"192.0.2.2:4001", "credential-one", 429},
		{"192.0.2.1:4002", "credential-two", 204},
		{"[::ffff:192.0.2.1]:4003", "credential-three", 429},
		{"192.0.2.2:4002", "credential-three", 204},
	} {
		request := httptest.NewRequest(http.MethodGet, APIPrefix+"/whoami", nil)
		request.RemoteAddr = step.ip
		request.Header.Set("Authorization", "Bearer "+step.token)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != step.status {
			t.Errorf("%s returned HTTP %d, want %d", step.ip, response.Code, step.status)
		}
	}
}

func TestRequestGuard_ConcurrentCommandsReleaseQuota(t *testing.T) {
	for _, dimension := range []string{"Token", "IP", "tenant"} {
		t.Run(dimension, func(t *testing.T) {
			policy := DefaultRequestPolicy()
			secondIP, secondToken := "192.0.2.2:4040", "credential-two"
			switch dimension {
			case "Token":
				policy.Token.Concurrent = 1
				secondToken = "credential-one"
			case "IP":
				policy.IP.Concurrent = 1
				secondIP = "192.0.2.1:4041"
			case "tenant":
				policy.Tenant.Concurrent = 1
			}
			guard, err := NewRequestGuard(policy)
			if err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			handler := guard.Wrap(withHubActor(accessREST, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == APIPrefix+"/hold" {
					close(started)
					<-r.Context().Done()
				}
				w.WriteHeader(http.StatusNoContent)
			}), func(_ context.Context, _ string) (Actor, error) {
				return Actor{ID: "agent"}, nil
			}))
			call := func(ctx context.Context, path, ip, token string) *httptest.ResponseRecorder {
				request := httptest.NewRequestWithContext(ctx, http.MethodGet, APIPrefix+path, nil)
				request.RemoteAddr = ip
				request.Header.Set("Authorization", "Bearer "+token)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				return response
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			first := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				first <- call(ctx, "/hold", "192.0.2.1:4040", "credential-one")
			}()
			select {
			case <-started:
			case response := <-first:
				t.Fatalf("first command ended before holding the %s quota: HTTP %d", dimension, response.Code)
			case <-time.After(3 * time.Second):
				t.Fatalf("first command did not acquire the %s quota", dimension)
			}
			response := call(ctx, "/whoami", secondIP, secondToken)
			if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") != "1" {
				t.Fatalf("blocked %s quota returned HTTP %d", dimension, response.Code)
			}
			stop()
			<-first
			if response := call(t.Context(), "/whoami", secondIP, secondToken); response.Code != http.StatusNoContent {
				t.Fatalf("released %s quota returned HTTP %d", dimension, response.Code)
			}
		})
	}
}

func TestRequestGuard_DebugLogDoesNotRecordSensitiveRequestData(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	guard, err := NewRequestGuard(DefaultRequestPolicy())
	if err != nil {
		t.Fatal(err)
	}
	route := APIPrefix + "/tasks/handoff"
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+route, func(w http.ResponseWriter, _ *http.Request) {
		writeFault(w, fault("VALIDATION", "A test field was rejected."))
	})
	handler := guard.Wrap(withHubActor(accessREST, mux, func(_ context.Context, _ string) (Actor, error) {
		return Actor{ID: "worker"}, nil
	}))
	bearer, cookie, lease, content, query := "bearer-fixture", "cookie-fixture", "lease-fixture", "body-fixture", "query-fixture"
	request := httptest.NewRequest(http.MethodPost, route+"?query="+query,
		strings.NewReader(`{"claim_token":"`+lease+`","body":"`+content+`"}`))
	request.Header.Set("Authorization", "Bearer "+bearer)
	request.Header.Set("Cookie", "session="+cookie)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != 400 || !strings.Contains(logged.String(), route) {
		t.Fatal("expected a validation fault and route-level debug logging")
	}
	for _, secret := range []string{bearer, cookie, lease, content, query} {
		if strings.Contains(logged.String(), secret) {
			t.Fatal("debug logging exposed sensitive request content")
		}
	}
}
