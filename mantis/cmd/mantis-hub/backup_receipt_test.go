// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"mantis.local/mantis/hub"
)

func TestBackupCLI_ReplaysCommittedFileWithoutOverwritingLaterVersion(t *testing.T) {
	for _, mode := range []string{"one-shot", "watch"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			database := filepath.Join(t.TempDir(), "hub.sqlite")
			writer, err := hub.Open(database, hub.Options{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = writer.Close() })
			if err := writer.Init(ctx); err != nil {
				t.Fatal(err)
			}
			peer, err := hub.Open(database, hub.Options{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = peer.Close() })
			const token = "synthetic-owner-token-for-backup-receipt-test"
			t.Setenv("MANTIS_TOKEN", token)
			owner, err := peer.Authenticate(ctx, token, token)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := peer.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
				t.Fatal(err)
			}
			handler, err := hub.NewHandler(writer, token)
			if err != nil {
				t.Fatal(err)
			}
			workspace := t.TempDir()
			file := filepath.Join(workspace, "AGENTS.md")
			if err := os.WriteFile(file, []byte("Original workspace rule"), 0600); err != nil {
				t.Fatal(err)
			}
			query := hub.MemoryQuery{Project: "demo", Scope: "file", Key: "test-machine/AGENTS.md"}
			drops := 1
			if mode == "watch" {
				drops = 2
			}
			type attempt struct{ input, output string }
			var mu sync.Mutex
			var attempts []attempt
			recovered := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				input, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(input))
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, r)
				attempts = append(attempts, attempt{string(input), rec.Body.String()})
				if len(attempts) == 1 && rec.Code == http.StatusOK {
					if _, err := peer.PutMemory(ctx, owner, hub.MemoryInput{MemoryQuery: query, Body: "Newer workspace rule"}); err != nil {
						t.Error(err)
					}
					if mode == "watch" {
						if err := os.Remove(file); err != nil {
							t.Error(err)
						}
					}
				}
				if len(attempts) <= drops && rec.Code == http.StatusOK {
					if mode == "watch" {
						var acknowledgment hub.Memory
						if err := json.Unmarshal(rec.Body.Bytes(), &acknowledgment); err != nil {
							t.Error(err)
							w.WriteHeader(http.StatusInternalServerError)
							return
						}
						acknowledgment.Body = "An unrelated successful backup"
						w.Header().Set("Content-Type", "application/json")
						if err := json.NewEncoder(w).Encode(acknowledgment); err != nil {
							t.Error(err)
						}
						return
					}
					conn, _, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					if err := conn.Close(); err != nil {
						t.Error(err)
					}
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(rec.Code)
				_, _ = w.Write(rec.Body.Bytes())
				if len(attempts) == drops+1 {
					close(recovered)
				}
			}))
			t.Cleanup(server.Close)
			args := []string{"backup", "-url", server.URL, "-project", "demo", "-machine", "test-machine", "-dir", workspace}
			if mode == "watch" {
				watchCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				exit := make(chan error, 1)
				go func() { exit <- run(watchCtx, append(args, "-watch", "15ms")) }()
				select {
				case <-recovered:
					cancel()
				case <-watchCtx.Done():
					t.Error("watch did not retry the original upload after the file disappeared")
				}
				if err := <-exit; err != nil {
					t.Fatal(err)
				}
			} else {
				args = append(args, "-backup-request-id", "original-workspace-backup")
				if err := run(ctx, args); err != nil {
					t.Fatal(err)
				}
			}
			mu.Lock()
			observed := append([]attempt(nil), attempts...)
			mu.Unlock()
			if len(observed) != drops+1 {
				t.Fatalf("saw %d uploads, expected %d", len(observed), drops+1)
			}
			for _, replay := range observed[1:] {
				if replay != observed[0] {
					t.Fatal("retry changed the request or recovered a different version")
				}
			}
			var original hub.Memory
			if err := json.Unmarshal([]byte(observed[0].output), &original); err != nil || original.Version != 1 {
				t.Fatalf("did not recover backup version 1: %v", err)
			}
			if mode == "one-shot" {
				if err := os.WriteFile(file, []byte("A changed payload"), 0600); err != nil {
					t.Fatal(err)
				}
				var fault *hub.Fault
				if err := run(ctx, args); !errors.As(err, &fault) || fault.Code != "CONFLICT" {
					t.Fatalf("reusing the backup ID with different contents must conflict: %v", err)
				}
			}
			current, err := peer.SearchMemory(ctx, owner, query)
			if err != nil || len(current) != 1 || current[0].Version != 2 || current[0].Body != "Newer workspace rule" {
				t.Fatalf("replaying the backup did not preserve the newer version: %+v (%v)", current, err)
			}
		})
	}
}
