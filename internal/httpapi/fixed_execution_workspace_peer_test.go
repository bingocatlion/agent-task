// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
)

func TestNativeWorkspacePeerDoesNotRetryAfterLostHTTPResponse(t *testing.T) {
	const token = "native-workspace-peer-fixture-token"
	const lease = "cef50a4a-8297-4ab2-8c2a-4b065d75a663"
	transfer := strings.Repeat("ab", nativeWorkspaceTransferIDBytes)
	commit := nativeWorkspacePeerRequest{ActorID: 42, RunID: "native-run", Operation: domain.RunnerWorkspaceOperationCheckpointCommit,
		LeaseID: lease, Generation: 2, TransferID: transfer}
	want := map[string]any{"actorId": float64(42), "runId": "native-run", "operation": "checkpoint_commit",
		"leaseId": lease, "generation": float64(2), "transferId": transfer}
	var received atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		if r.Method != http.MethodPost || r.URL.RequestURI() != nativeRunnerWorkspacePeerPath ||
			r.Header.Get("Content-Type") != "application/json" || len(r.Header.Values(engine.ControlTokenHeader)) != 1 ||
			r.Header.Get(engine.ControlTokenHeader) != token || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Errorf("unexpected peer request method, route or credentials")
		}
		var body map[string]any
		if err := decodeNativeWorkspaceJSON(r.Body, &body); err != nil || !reflect.DeepEqual(body, want) {
			t.Errorf("unexpected native checkpoint commit fields: %+v (%v)", body, err)
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("could not simulate the lost HTTP acknowledgement: %v", err)
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()

	peer, err := newNativeWorkspacePeer(server.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if response, err := peer.forward(ctx, commit); err == nil || response.Status != 0 || received.Load() != 1 {
		t.Fatalf("lost checkpoint acknowledgement was accepted or retried: status=%d requests=%d error=%v", response.Status, received.Load(), err)
	}
}
