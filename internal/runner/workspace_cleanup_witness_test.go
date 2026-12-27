//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestRecoverableBoundCleanupHandlesBothDetachmentBoundaries(t *testing.T) {
	for _, phase := range []string{"rename_before_witness", "partial_removal_after_witness"} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			root, _, identity := boundWorkspaceFixture(t)
			task := domain.RunnerTask{ID: "rt-scc-" + strings.Repeat("d", 64), RunID: "run-one", RunnerID: "fixture-runner",
				Workspace: "runs/run-one", ExpectedWorkspaceIdentity: identity, WorkspaceCleanupGeneration: 1, Attempt: 2}
			base, baseInfo, err := openBoundPath(nil, root)
			if err != nil {
				t.Fatal(err)
			}
			defer base.Close()
			runs, runsInfo, err := openBoundPath(base, "runs")
			if err != nil {
				t.Fatal(err)
			}
			defer runs.Close()
			witnesses, _, err := openPrivateCleanupDir(base, boundCleanupDirectory)
			if err != nil {
				t.Fatal(err)
			}
			defer witnesses.Close()
			stage, stageInfo, err := openPrivateCleanupDir(witnesses, task.ID)
			if err != nil {
				t.Fatal(err)
			}
			defer stage.Close()
			var expected string
			if phase == "rename_before_witness" {
				if err := detachCleanupWorkspace(runs, stage, task.RunID); err != nil {
					t.Fatal(err)
				}
			} else {
				witness := boundCleanupWitness{Version: 1, Scope: boundCleanupScope{Runner: task.RunnerID, Task: task.ID,
					Run: task.RunID, Workspace: task.Workspace, Identity: identity, Generation: task.WorkspaceCleanupGeneration},
					Base: boundWorkspaceFileKey(baseInfo), Runs: boundWorkspaceFileKey(runsInfo), Stage: boundWorkspaceFileKey(stageInfo)}
				raw, err := prepareBoundCleanupWitness(ctx, root, runs, stage, witness, func() {})
				if err != nil {
					t.Fatal(err)
				}
				digest := sha256.Sum256(raw)
				expected = hex.EncodeToString(digest[:])
				// Recursive deletion can remove the marker and workspace
				// child while leaving the detached original directory.
				if err := stage.Remove(filepath.Join(detachedRunName, domain.RunnerWorkspaceIdentityMarker)); err != nil {
					t.Fatal(err)
				}
				if err := stage.RemoveAll(filepath.Join(detachedRunName, boundWorkspaceChild)); err != nil {
					t.Fatal(err)
				}
			}
			proof, err := recoverBoundRunnerWorkspace(ctx, root, task, func() { t.Fatal("recovery closed a potentially replacement sandbox") })
			if err != nil || !domain.ValidRunnerWorkspaceIdentity(proof) || expected != "" && proof != expected {
				t.Fatalf("did not recover the exact original detachment: %q %v", proof, err)
			}
			if _, err := stage.Lstat(detachedRunName); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the original detached tree remained: %v", err)
			}
			if _, err := stage.Lstat(boundCleanupWitnessFile); err != nil {
				t.Fatalf("recovery removed its durable witness before settlement: %v", err)
			}
		})
	}
}

func TestNativeCleanupReplaysCompletionAfterAcknowledgmentOutage(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	task := domain.RunnerTask{
		ID: "rt-scc-" + strings.Repeat("c", 64), RunnerID: "cleanup-runner", RunID: "run-one",
		Provider: "terminal", Action: domain.RunnerTaskActionCleanupRun, Workspace: "runs/run-one",
		ExpectedWorkspaceIdentity: identity, WorkspaceCleanupGeneration: 3, Attempt: 1,
	}
	type completion struct {
		attempt string
		request CompleteRequest
	}
	completions := make(chan completion, 8)
	starts := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cleanup-fixture-session" ||
			!strings.HasPrefix(r.URL.Path, "/runners/tasks/"+task.ID+"/") {
			t.Errorf("unexpected cleanup request %s", r.URL.Path)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		attempt := r.Header.Get(domain.RunnerTaskAttemptHeader)
		switch filepath.Base(r.URL.Path) {
		case "renew":
			_ = json.NewEncoder(w).Encode(RenewResponse{LeaseUntil: time.Now().Add(time.Minute)})
		case "start":
			starts <- attempt
		case "events":
			w.WriteHeader(http.StatusNoContent)
		case "complete":
			var request CompleteRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode cleanup completion: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			completions <- completion{attempt: attempt, request: request}
			if attempt == "1" {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		default:
			t.Errorf("unexpected cleanup operation %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)

	cfg := Config{ServerURL: server.URL, BootstrapToken: "fixture", DefaultWorkspaceRoot: root,
		StatePath: filepath.Join(root, "runner.json")}
	first, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.saveState(daemonState{RunnerID: task.RunnerID, SessionToken: "cleanup-fixture-session"}); err != nil {
		t.Fatal(err)
	}
	first.client.SetSession(first.state.SessionToken)
	first.running = 1
	first.executeTask(t.Context(), task)
	if got := len(completions); got != 3 {
		t.Fatalf("outage sent %d completion requests, want exactly three retries of the original result", got)
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("native cleanup did not detach the original workspace: %v", err)
	}
	witnessPath := filepath.Join(root, boundCleanupDirectory, task.ID, boundCleanupWitnessFile)
	witness, err := os.ReadFile(witnessPath)
	if err != nil {
		t.Fatalf("unacknowledged cleanup lost its durable witness: %v", err)
	}
	digest := sha256.Sum256(witness)
	expectedWitness := hex.EncodeToString(digest[:])
	assertCompletion := func(expectedAttempt string) {
		t.Helper()
		select {
		case got := <-completions:
			if got.attempt != expectedAttempt || got.request.Status != domain.RunnerTaskSuccess ||
				got.request.Outputs == nil || got.request.Outputs.WorkspaceIdentity != identity ||
				got.request.Outputs.WorkspaceCleanupWitness != expectedWitness {
				t.Fatalf("attempt %s did not report the original cleanup: %+v", expectedAttempt, got)
			}
		default:
			t.Fatalf("attempt %s did not report completion", expectedAttempt)
		}
	}
	for range 3 {
		assertCompletion("1")
	}

	restarted, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	state, err := restarted.loadState()
	if err != nil {
		t.Fatal(err)
	}
	restarted.client.SetSession(state.SessionToken)
	restarted.running = 1
	next := task
	next.Attempt++
	restarted.executeTask(t.Context(), next)
	assertCompletion("2")
	if len(starts) != 2 || <-starts != "1" || <-starts != "2" || len(completions) != 0 {
		t.Fatal("each claimed attempt must start once and the restarted Runner must report one terminal result")
	}
	if raw, err := os.ReadFile(witnessPath); err != nil || recoveryHash(raw) != expectedWitness {
		t.Fatalf("restart changed the original cleanup witness: %v", err)
	}
}
