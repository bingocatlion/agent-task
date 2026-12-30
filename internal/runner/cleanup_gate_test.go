// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestCleanupRunWaitsForReaderAndReleasesGateBeforeReceipt(t *testing.T) {
	root := t.TempDir()
	const runID = "cleanup-gate-fixture"
	workspace := filepath.Join(root, "runs", runID, "workspace")
	if err := os.MkdirAll(workspace, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(workspace, "exists-until-cleanup")
	if err := os.WriteFile(marker, []byte("marker"), 0o600); err != nil {
		t.Fatal(err)
	}
	type completion struct {
		status       string
		lockReleased bool
	}
	started, renewed := make(chan struct{}, 1), make(chan struct{}, 1)
	finished := make(chan completion, 1)
	var localGate atomic.Pointer[workspaceGate]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch filepath.Base(req.URL.Path) {
		case "renew":
			select {
			case renewed <- struct{}{}:
			default:
			}
			_ = json.NewEncoder(w).Encode(RenewResponse{LeaseUntil: time.Now().Add(time.Minute)})
		case "start":
			started <- struct{}{}
			_, _ = w.Write([]byte("{}"))
		case "complete":
			var result CompleteRequest
			_ = json.NewDecoder(req.Body).Decode(&result)
			gate := localGate.Load()
			released := gate != nil && gate.TryLock()
			if released {
				gate.Unlock()
			}
			finished <- completion{status: result.Status, lockReleased: released}
			_, _ = w.Write([]byte("{}"))
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	defer server.Close()
	daemon, err := New(Config{ServerURL: server.URL, BootstrapToken: "fixture",
		StatePath: filepath.Join(root, "state.json"), DefaultWorkspaceRoot: root})
	if err != nil {
		t.Fatal(err)
	}
	gate := daemon.workspaceGate(runID)
	localGate.Store(gate)
	gate.RLock()
	var once sync.Once
	unlock := func() { once.Do(gate.RUnlock) }
	defer unlock()

	task := domain.RunnerTask{ID: "cleanup-fixture", RunID: runID, Workspace: "runs/" + runID,
		Provider: "terminal", Action: domain.RunnerTaskActionCleanupRun, Attempt: 1}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		daemon.executeTask(ctx, task)
	}()
	select {
	case <-renewed:
	case <-ctx.Done():
		t.Fatal("cleanup lease did not renew while waiting")
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
waitWriter:
	for {
		select {
		case <-started:
			t.Fatal("cleanup started while another task held the workspace's read gate")
		case <-ctx.Done():
			t.Fatal("cleanup never waited for the exclusive workspace gate")
		case <-ticker.C:
			if !gate.TryRLock() {
				break waitWriter
			}
			gate.RUnlock()
		}
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("cleanup removed files before its exclusive lock: %v", err)
	}
	unlock()
	select {
	case result := <-finished:
		if result.status != domain.RunnerTaskSuccess || !result.lockReleased {
			t.Fatalf("cleanup did not complete with the workspace gate released: %+v", result)
		}
	case <-ctx.Done():
		t.Fatal("cleanup did not report a terminal receipt")
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("cleanup did not drain its lease after terminal receipt")
	}
	if _, err := os.Stat(filepath.Dir(workspace)); !os.IsNotExist(err) {
		t.Fatalf("workspace was not removed after unlocking: %v", err)
	}
}
