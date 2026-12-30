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

func TestClaimedTaskRenewsWhileWaitingForWorkspace(t *testing.T) {
	renewed := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if filepath.Base(r.URL.Path) == "renew" {
			select {
			case renewed <- struct{}{}:
			default:
			}
			_ = json.NewEncoder(w).Encode(RenewResponse{LeaseUntil: time.Now().Add(time.Minute)})
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()
	d, err := New(Config{ServerURL: server.URL, BootstrapToken: "local-test", StatePath: filepath.Join(t.TempDir(), "state.json")})
	if err != nil {
		t.Fatal(err)
	}
	gate := d.workspaceGate("preparing")
	gate.Lock()
	var once sync.Once
	unlock := func() { once.Do(gate.Unlock) }
	defer unlock()
	done := make(chan struct{})
	go func() {
		d.executeTask(context.Background(), domain.RunnerTask{ID: "preparing-task", RunID: "preparing", Action: "unsupported-test-action"})
		close(done)
	}()
	select {
	case <-renewed:
	case <-time.After(2 * time.Second):
		t.Fatal("claimed task did not renew before acquiring its workspace")
	}
	unlock()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("task did not release its lease loop")
	}
}

func TestTaskLeaseLoopRenewsDuringPreparationAndCancelsOnRejection(t *testing.T) {
	for _, kind := range []string{"cancel", "lost", "unauthorized", "transient"} {
		t.Run(kind, func(t *testing.T) {
			var renewals atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := renewals.Add(1)
				w.Header().Set("Content-Type", "application/json")
				if n == 1 && kind == "transient" {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if n < 3 {
					_ = json.NewEncoder(w).Encode(RenewResponse{LeaseUntil: time.Now().Add(time.Minute)})
					return
				}
				switch kind {
				case "lost":
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`{"error":"task lease lost"}`))
				case "unauthorized":
					w.WriteHeader(http.StatusUnauthorized)
				default:
					_ = json.NewEncoder(w).Encode(RenewResponse{DesiredState: domain.RunnerTaskDesiredCancel})
				}
			}))
			defer server.Close()
			d := &Daemon{client: NewClient(server.URL)}
			until := time.Now().Add(time.Minute)
			ctx, stop := d.keepTaskLease(context.Background(), domain.RunnerTask{ID: "slow-preparation", LeaseUntil: &until}, 10*time.Millisecond)
			defer stop()
			if !taskLeaseManaged(ctx) {
				t.Fatal("processes would start a duplicate renewal loop")
			}
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("task preparation did not stop after cancellation or lost lease")
			}
			if renewals.Load() < 3 {
				t.Fatalf("preparation did not renew continuously: %d", renewals.Load())
			}
		})
	}
}

func TestTaskLeaseStopsAtLastAcknowledgedExpiry(t *testing.T) {
	finished := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-finished:
		}
	}))
	defer server.Close()
	defer close(finished)
	d := &Daemon{client: NewClient(server.URL)}
	until := time.Now().Add(40 * time.Millisecond)
	ctx, stop := d.keepTaskLease(context.Background(), domain.RunnerTask{ID: "lost-network", LeaseUntil: &until}, time.Second)
	defer stop()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("preparation outlived its acknowledged lease after losing network")
	}
}

func TestCanceledTaskWaitingForWorkspaceDoesNotPrepareIt(t *testing.T) {
	for _, cancellation := range []string{"runner shutdown", "already expired", "platform cancellation while queued", "exclusive family cancellation", "lease lost while waiting"} {
		t.Run(cancellation, func(t *testing.T) {
			root := t.TempDir()
			renewing := make(chan struct{}, 1)
			completions := make(chan CompleteRequest, 1)
			var renewals atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.Header.Get(domain.RunnerTaskAttemptHeader); got != "2" {
					t.Errorf("%s used attempt %q, want 2", r.URL.Path, got)
				}
				switch filepath.Base(r.URL.Path) {
				case "renew":
					renewals.Add(1)
					select {
					case renewing <- struct{}{}:
					default:
					}
					if cancellation == "lease lost while waiting" {
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"error":"task lease lost"}`))
						return
					}
					_ = json.NewEncoder(w).Encode(RenewResponse{LeaseUntil: time.Now().Add(time.Minute)})
				case "complete":
					var completion CompleteRequest
					if err := json.NewDecoder(r.Body).Decode(&completion); err != nil {
						t.Errorf("decode completion: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					completions <- completion
					if cancellation == "lease lost while waiting" {
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"error":"task lease lost"}`))
					}
				default:
					t.Errorf("canceled task called %s", r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			t.Cleanup(server.Close)
			d, err := New(Config{ServerURL: server.URL, BootstrapToken: "fixture", DefaultWorkspaceRoot: root,
				StatePath: filepath.Join(root, "runner.json")})
			if err != nil {
				t.Fatal(err)
			}
			gate := d.workspaceGate("run-queued")
			gate.Lock()
			unlock := sync.OnceFunc(gate.Unlock)
			defer unlock()
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			until := time.Now().Add(time.Minute)
			if cancellation == "already expired" {
				until = time.Now().Add(-time.Minute)
			}
			task := domain.RunnerTask{ID: "task-queued", RunID: "run-queued", Provider: "terminal", Command: "printf ran > started",
				Workspace: "runs/run-queued/workspace", Attempt: 2, LeaseUntil: &until}
			if cancellation == "exclusive family cancellation" {
				task.ID = domain.RunnerFamilyScriptTaskPrefix + "queued"
			}
			done := make(chan struct{})
			d.running = 1
			go func() {
				defer close(done)
				d.executeTask(ctx, task)
			}()
			if cancellation != "already expired" {
				select {
				case <-renewing:
				case <-time.After(2 * time.Second):
					t.Fatal("queued task did not renew its lease")
				}
				switch cancellation {
				case "runner shutdown":
					stop()
				case "platform cancellation while queued", "exclusive family cancellation":
					d.signalTaskControl(task.ID, domain.RunnerTaskDesiredCancel)
				}
			}
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				unlock()
				<-done
				t.Fatal("canceled task retained its Runner slot until the active workspace writer released the gate")
			}
			if gate.TryRLock() {
				gate.RUnlock()
				t.Fatal("canceled attempt released the active writer's gate")
			}
			unlock()
			if !gate.TryLock() {
				t.Fatal("canceled attempt still blocked the next owner")
			}
			gate.Unlock()
			select {
			case completion := <-completions:
				if completion.Status != domain.RunnerTaskCanceled || completion.ExitCode != nil {
					t.Errorf("expected canceled attempt, got %+v", completion)
				}
				if cancellation == "exclusive family cancellation" {
					if completion.Outputs == nil || !completion.Outputs.WorkspaceNotPrepared {
						t.Errorf("family lease needs proof no workspace was prepared: %+v", completion.Outputs)
					}
				} else if completion.Outputs != nil {
					t.Errorf("canceled attempt published output: %+v", completion.Outputs)
				}
			default:
				t.Error("missing terminal receipt")
			}
			if _, err := os.Stat(filepath.Join(root, "runs", "run-queued")); !os.IsNotExist(err) {
				t.Errorf("canceled attempt prepared its workspace: %v", err)
			}
			if cancellation == "already expired" && renewals.Load() != 0 {
				t.Error("Runner renewed an already expired claim")
			}
		})
	}
}
