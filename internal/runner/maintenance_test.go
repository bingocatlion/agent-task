package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"

	"github.com/gorilla/websocket"
)

func TestRunnerMaintenanceRetriesAcrossControlReconnectAndStopsOnShutdown(t *testing.T) {
	const wait = 10 * time.Second
	binary, err := currentRunnerExecutable()
	if err != nil {
		t.Fatal(err)
	}
	currentHash, err := hashFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	t.Setenv("AGENTFLOW_RUNNER_BINARY", filepath.Join(root, "agentflow-runner-{os}-{arch}"))

	type metadataRequest struct {
		reply    chan int
		canceled chan struct{}
	}
	metadata := make(chan metadataRequest)
	controls := make(chan *websocket.Conn)
	var metadataCount, downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/runners/register":
			_ = json.NewEncoder(w).Encode(RegisterResponse{RunnerID: "maintenance-runner", SessionToken: "fixture"})
		case "/runners/connect":
			conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
			if err != nil {
				return
			}
			select {
			case controls <- conn:
			case <-t.Context().Done():
				_ = conn.Close()
			}
		case "/runners/heartbeat":
			fmt.Fprint(w, `{}`)
		case "/runners/tasks/claim":
			// Keep preflight idle so automatic updates never race manual maintenance.
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
			case <-t.Context().Done():
			}
		case "/runners/agentflow-runner":
			query := r.URL.Query()
			if query.Get("os") != runtime.GOOS || query.Get("arch") != runtime.GOARCH {
				// The macOS startup sync asks separately for the Linux Docker helper.
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if query.Get("metadata") != "1" {
				downloads.Add(1)
				http.NotFound(w, r)
				return
			}
			metadataCount.Add(1)
			request := metadataRequest{reply: make(chan int, 1), canceled: make(chan struct{})}
			select {
			case metadata <- request:
			case <-r.Context().Done():
				return
			case <-t.Context().Done():
				return
			}
			select {
			case status := <-request.reply:
				w.WriteHeader(status)
				if status == http.StatusOK {
					fmt.Fprintf(w, `{"sha256":%q}`, currentHash)
				}
			case <-r.Context().Done():
				close(request.canceled)
			case <-t.Context().Done():
			}
		case "/runners/disconnect":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	extras := make(map[string]string, len(defaultProviders))
	for _, provider := range defaultProviders {
		extras[provider.Kind] = filepath.Join(root, "absent", provider.Binary)
	}
	d, err := New(Config{
		ServerURL: server.URL, BootstrapToken: "fixture",
		StatePath: filepath.Join(root, "runner-state.json"), DefaultWorkspaceRoot: root, ExtraBinaries: extras,
	})
	if err != nil {
		t.Fatal(err)
	}
	daemonCtx, stop := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	var runErr error
	go func() {
		defer close(stopped)
		runErr = d.Run(daemonCtx)
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-stopped:
			if runErr != nil {
				t.Errorf("Runner stopped with %v", runErr)
			}
		case <-time.After(wait):
			t.Error("Runner did not stop")
		}
	})

	acceptControl := func() *websocket.Conn {
		t.Helper()
		select {
		case conn := <-controls:
			t.Cleanup(func() { _ = conn.Close() })
			_ = conn.SetReadDeadline(time.Now().Add(wait))
			var hello controlMessage
			if err := conn.ReadJSON(&hello); err != nil || hello.Type != "hello" {
				t.Fatalf("control hello = %+v, %v", hello, err)
			}
			return conn
		case <-time.After(wait):
			t.Fatal("Runner did not open its control connection")
			return nil
		}
	}
	waitForMetadata := func() metadataRequest {
		t.Helper()
		select {
		case request := <-metadata:
			return request
		case <-time.After(wait):
			t.Fatal("Runner did not request build metadata")
			return metadataRequest{}
		}
	}

	peer := acceptControl()
	apply := domain.RunnerMaintenanceRequest{Apply: true}
	statusOnly := domain.RunnerMaintenanceRequest{StatusOnly: true}
	assertStatus := func(id string, request domain.RunnerMaintenanceRequest, want string) {
		t.Helper()
		if got := requestRunnerMaintenance(t, peer, id, request); got.Status != want || got.Current != runnerVersion {
			t.Fatalf("%s returned %+v, want %s for Runner %s", id, got, want, runnerVersion)
		}
	}
	waitForStatus := func(want string) domain.RunnerMaintenanceResult {
		t.Helper()
		var result domain.RunnerMaintenanceResult
		waitFor(t, wait, want+" maintenance result", func() bool {
			result = requestRunnerMaintenance(t, peer, "status", statusOnly)
			return result.Status == want
		})
		if result.Current != runnerVersion {
			t.Fatalf("%s result reported Runner version %q, want %q", want, result.Current, runnerVersion)
		}
		return result
	}
	assertStatus("apply", apply, "updating")
	first := waitForMetadata()
	assertStatus("duplicate", apply, "updating")
	assertStatus("inspect-in-flight", domain.RunnerMaintenanceRequest{}, "updating")
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	peer = acceptControl()
	assertStatus("reconnected-status", statusOnly, "updating")
	first.reply <- http.StatusOK
	waitForStatus("current")

	assertStatus("apply-before-error", apply, "updating")
	waitForMetadata().reply <- http.StatusServiceUnavailable
	if failed := waitForStatus("failed"); failed.Message == "" {
		t.Fatal("failed maintenance result did not explain the failure")
	}

	assertStatus("retry", apply, "updating")
	waitForMetadata().reply <- http.StatusOK
	waitForStatus("current")

	assertStatus("apply-before-shutdown", apply, "updating")
	last := waitForMetadata()
	stop()
	select {
	case <-last.canceled:
	case <-time.After(wait):
		t.Fatal("daemon shutdown left the maintenance request running")
	}
	select {
	case <-stopped:
	case <-time.After(wait):
		t.Fatal("daemon did not stop after canceling maintenance")
	}
	if got := metadataCount.Load(); got != 4 {
		t.Errorf("build metadata requests = %d, want one per accepted attempt", got)
	}
	if got := downloads.Load(); got != 0 {
		t.Errorf("Runner requested %d binary downloads for failed or current builds", got)
	}
}

func requestRunnerMaintenance(t *testing.T, conn *websocket.Conn, id string, request domain.RunnerMaintenanceRequest) domain.RunnerMaintenanceResult {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	_ = conn.SetWriteDeadline(deadline)
	_ = conn.SetReadDeadline(deadline)
	if err := conn.WriteJSON(controlMessage{Type: "workspace.request", RequestID: id, WorkspaceRequest: &domain.RunnerWorkspaceRequest{
		Operation: domain.RunnerWorkspaceOperationMaintenance, Maintenance: &request,
	}}); err != nil {
		t.Fatal(err)
	}
	var message controlMessage
	if err := conn.ReadJSON(&message); err != nil {
		t.Fatal(err)
	}
	response := message.WorkspaceResponse
	if message.Type != "workspace.response" || message.RequestID != id || response == nil || response.Status != http.StatusOK || response.Error != "" {
		t.Fatalf("%s received unexpected control reply: %+v, response %+v", id, message, response)
	}
	var result domain.RunnerMaintenanceResult
	if err := json.Unmarshal(response.Payload, &result); err != nil {
		t.Fatalf("%s returned invalid maintenance result: %v", id, err)
	}
	return result
}
