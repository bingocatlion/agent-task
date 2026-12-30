// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestInvocationPreparationCancellationPreservesCurrentWorkspace(t *testing.T) {
	const gate = ".agentflow/gate-results/current.json"
	const input = ".agentflow/inputs/current/plan.md"
	const archive = "archived-result.md"
	for _, name := range []string{"already canceled", "waiting for input transfer"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			const originalGate = `{"decision":"pass"}`
			if err := os.MkdirAll(filepath.Join(root, filepath.Dir(gate)), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, gate), []byte(originalGate), 0o644); err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/runners/tasks/current/input-file" || r.URL.Query().Get("path") != input {
					t.Errorf("unexpected artifact transfer: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				close(started)
				select {
				case <-release:
					_, _ = io.WriteString(w, "original input")
				case <-r.Context().Done():
				}
			}))
			t.Cleanup(srv.Close)
			defer unblock()
			d := &Daemon{client: NewClient(srv.URL)}
			active := make(chan error, 1)
			if name == "waiting for input transfer" {
				go func() {
					active <- d.prepareTaskInvocation(t.Context(), root, domain.RunnerTask{
						ID: "current", Invocation: &domain.RunnerInvocation{Inputs: []domain.RunnerInputFile{
							{Path: input, ArtifactID: "fixture-blob"},
						}},
					})
				}()
				select {
				case <-started:
				case <-time.After(2 * time.Second):
					t.Fatal("current attempt did not start its artifact transfer")
				}
			}

			canceled, stop := context.WithCancel(t.Context())
			defer stop()
			const staleOutput = "old result"
			task := domain.RunnerTask{ID: "canceled", Invocation: &domain.RunnerInvocation{
				GateResultPath: gate,
				Inputs:         []domain.RunnerInputFile{{Path: input, Content: "old input"}},
				ArchivedFiles:  []domain.WorkspaceArtifactFile{{Path: archive, Content: staleOutput, SHA256: recoveryHash([]byte(staleOutput))}},
			}}
			finished := make(chan error, 1)
			if name == "already canceled" {
				stop()
			}
			go func() { finished <- d.prepareTaskInvocation(canceled, root, task) }()
			stop()
			select {
			case err := <-finished:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled artifact preparation returned %v", err)
				}
			case <-time.After(2 * time.Second):
				unblock()
				<-finished
				t.Fatal("canceled artifact preparation waited for another attempt's input transfer")
			}
			unblock()
			if name == "waiting for input transfer" {
				if err := <-active; err != nil {
					t.Fatalf("canceling a waiter interrupted the current input transfer: %v", err)
				}
			}
			if body, err := os.ReadFile(filepath.Join(root, gate)); err != nil || string(body) != originalGate {
				t.Fatalf("canceled preparation modified the current gate receipt: %q %v", body, err)
			}
			if _, err := os.Stat(filepath.Join(root, archive)); !os.IsNotExist(err) {
				t.Fatalf("canceled preparation wrote an archived output: %v", err)
			}
			body, err := os.ReadFile(filepath.Join(root, input))
			if name == "already canceled" && !os.IsNotExist(err) ||
				name == "waiting for input transfer" && (err != nil || string(body) != "original input") {
				t.Fatalf("canceled preparation modified the current input: %q %v", body, err)
			}
		})
	}
}
