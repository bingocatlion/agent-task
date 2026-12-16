package runtime

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestCodexRunnerLoginRelayReportsClosedOutcomes(t *testing.T) {
	const privateResponse = "private issuer fixture response"
	tests := []struct {
		name           string
		localStatus    int
		issuerStatus   int
		issuerDeadline bool
		issuerCalls    int32
		want           []runnerLoginObservation
	}{
		{name: "ready without request", want: []runnerLoginObservation{{outcome: "ready"}}},
		{name: "invalid local nonce", localStatus: http.StatusBadRequest,
			want: []runnerLoginObservation{{outcome: "ready"}, {outcome: "request"}, {outcome: "local_rejected"}}},
		{name: "issuer authentication response", localStatus: http.StatusServiceUnavailable, issuerStatus: http.StatusUnauthorized, issuerCalls: 1,
			want: []runnerLoginObservation{{outcome: "ready"}, {outcome: "request"}, {outcome: "issuer_http", status: http.StatusUnauthorized}}},
		{name: "issuer transport deadline", localStatus: http.StatusServiceUnavailable, issuerDeadline: true, issuerCalls: 1,
			want: []runnerLoginObservation{{outcome: "ready"}, {outcome: "request"}, {outcome: "transport_deadline"}}},
		{name: "successful refresh", localStatus: http.StatusOK, issuerStatus: http.StatusOK, issuerCalls: 1,
			want: []runnerLoginObservation{{outcome: "ready"}, {outcome: "request"}, {outcome: "issuer_http", status: http.StatusOK}, {outcome: "success"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source, _, renewed := managedLoginFixture(t, "codex")
			fresh, err := parseRunnerOAuth("codex", renewed)
			if err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				calls.Add(1)
				_, _ = io.Copy(io.Discard, request.Body)
				if test.issuerDeadline {
					<-request.Context().Done()
					return
				}
				if test.issuerStatus == 0 {
					t.Error("a local relay guard let an exchange reach the issuer")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.WriteHeader(test.issuerStatus)
				if test.issuerStatus == http.StatusOK {
					_ = json.NewEncoder(w).Encode(map[string]string{"access_token": fresh.access, "refresh_token": fresh.refresh})
					return
				}
				_, _ = io.WriteString(w, privateResponse)
			}))
			defer issuer.Close()
			t.Setenv("CODEX_REFRESH_TOKEN_URL_OVERRIDE", issuer.URL)
			client := issuer.Client()
			if test.issuerDeadline {
				client.Timeout = 200 * time.Millisecond
			}
			manager := &runnerLoginManager{stateDir: t.TempDir(), client: client}
			lease, err := newRunnerLoginLease(t.Context(), manager, source, false)
			if err != nil {
				t.Fatal(err)
			}
			defer lease.close()
			var events []domain.TelemetryEvent
			var eventsMu sync.Mutex
			stop := ObserveCodexRunnerLogin(CommandSpec{runnerLogin: lease}, func(event domain.TelemetryEvent) {
				eventsMu.Lock()
				defer eventsMu.Unlock()
				events = append(events, event)
			})
			defer stop()
			if test.localStatus != 0 {
				nonce := lease.id
				if test.localStatus == http.StatusBadRequest {
					nonce = "synthetic invalid nonce"
				}
				body, _ := json.Marshal(map[string]string{"grant_type": "refresh_token", "refresh_token": nonce})
				relayClient := &http.Client{Transport: &http.Transport{}, Timeout: 3 * time.Second}
				defer relayClient.CloseIdleConnections()
				response, err := relayClient.Post(lease.endpoint, "application/json", bytes.NewReader(body))
				if err != nil {
					t.Fatal("could not reach simulated Runner relay")
				}
				result, err := io.ReadAll(response.Body)
				_ = response.Body.Close()
				if err != nil || response.StatusCode != test.localStatus {
					t.Fatalf("relay status = %d, want %d", response.StatusCode, test.localStatus)
				}
				if test.localStatus == http.StatusServiceUnavailable && string(result) != `{"error":"temporarily_unavailable"}` ||
					test.localStatus == http.StatusOK && bytes.Contains(result, []byte(fresh.refresh)) {
					t.Fatal("existing refresh response contract changed")
				}
			}
			if calls.Load() != test.issuerCalls {
				t.Fatalf("issuer calls=%d, want %d", calls.Load(), test.issuerCalls)
			}
			eventsMu.Lock()
			defer eventsMu.Unlock()
			var got []runnerLoginObservation
			for _, event := range events {
				if event.Name != RunnerLoginRefreshEvent || event.Message != "" || event.SessionID != "" {
					t.Fatal("relay observation contained unexpected details")
				}
				outcome, _ := event.Attributes["outcome"].(string)
				status, _ := event.Attributes["httpStatus"].(int)
				got = append(got, runnerLoginObservation{outcome: outcome, status: status})
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("relay outcomes = %#v, want %#v", got, test.want)
			}
			payload, err := json.Marshal(events)
			for _, marker := range []string{issuer.URL, lease.endpoint, lease.id, privateResponse, "host-refresh", "account-a", "user-a", fresh.access} {
				if err != nil || strings.Contains(string(payload), marker) {
					t.Fatal("relay diagnostic retained private data")
				}
			}
		})
	}
}
