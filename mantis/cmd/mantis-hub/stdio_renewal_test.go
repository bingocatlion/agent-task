// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

func TestStdioProxy_ReplaysAutomaticRenewal(t *testing.T) {
	const fixtureAddress = "MANTIS_STDIO_RENEWAL_TEST_URL"
	if address := os.Getenv(fixtureAddress); address != "" {
		if err := stdioProxy(t.Context(), []string{"-url", address, "-heartbeat", "80ms"}); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}
	for _, failure := range []string{"lost-response", "truncated-response", "commit-unknown"} {
		t.Run(failure, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			var clock atomic.Int64
			clock.Store(time.Now().UnixMilli())
			store, err := hub.Open(filepath.Join(t.TempDir(), "hub.db"), hub.Options{
				Now: func() time.Time { return time.UnixMilli(clock.Load()).UTC() },
			})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			if err := store.Init(ctx); err != nil {
				t.Fatal(err)
			}
			const ownerKey = "synthetic-stdio-renewal-owner-key-local"
			owner, err := store.Authenticate(ctx, ownerKey, ownerKey)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
				t.Fatal(err)
			}
			agent, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "stdio worker", Scope: "write"})
			if err != nil {
				t.Fatal(err)
			}
			task, err := store.CreateTask(ctx, owner, hub.CreateTaskInput{Project: "demo", RequestID: "fixture-task",
				TaskDraft: hub.TaskDraft{Title: "Recover the committed heartbeat"}})
			if err != nil {
				t.Fatal(err)
			}
			handler, err := hub.NewHandler(store, ownerKey)
			if err != nil {
				t.Fatal(err)
			}
			type heartbeatObservation struct {
				input hub.HeartbeatInput
				until time.Time
			}
			observed := make(chan heartbeatObservation, 16)
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				call, ok, err := readStdioFixtureCall(req)
				if err != nil {
					http.Error(w, "cannot read fixture request", http.StatusBadRequest)
					return
				}
				if !ok || call.Params.Name != "heartbeat" {
					handler.ServeHTTP(w, req)
					return
				}
				var input hub.HeartbeatInput
				if err := json.Unmarshal(call.Params.Arguments, &input); err != nil {
					t.Error(err)
					http.Error(w, "invalid fixture heartbeat", http.StatusBadRequest)
					return
				}
				attempt := attempts.Add(1)
				clock.Add(1000)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, req)
				var reply struct {
					Result struct {
						IsError bool `json:"isError"`
						Body    struct {
							Data hub.TaskDetail `json:"data"`
						} `json:"structuredContent"`
					} `json:"result"`
				}
				if err := json.Unmarshal(response.Body.Bytes(), &reply); err != nil || response.Code != http.StatusOK ||
					reply.Result.IsError || reply.Result.Body.Data.LeaseUntil == nil {
					t.Errorf("fixture heartbeat did not commit: HTTP %d, invalid result %t, decode error %v",
						response.Code, reply.Result.IsError, err)
					http.Error(w, "fixture heartbeat failed", http.StatusInternalServerError)
					return
				}
				select {
				case observed <- heartbeatObservation{input: input, until: *reply.Result.Body.Data.LeaseUntil}:
				default:
				}
				mode := ""
				if attempt == 1 {
					mode = failure
				}
				writeStdioFixtureResponse(t, w, response, call.ID, mode)
			}))
			defer server.Close()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStdioProxy_ReplaysAutomaticRenewal$")
			cmd.Env = append(os.Environ(), fixtureAddress+"="+server.URL, "MANTIS_TOKEN="+agent.Token)
			cmd.Stderr = os.Stderr
			client := mcp.NewClient(&mcp.Implementation{Name: "stdio-renewal-fixture", Version: "1"}, nil)
			session, err := client.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			claim, err := session.CallTool(ctx, &mcp.CallToolParams{
				Name: "claim_task", Arguments: hub.ClaimTaskInput{Project: "demo", TaskID: task.ID},
			})
			if err != nil || claim.IsError {
				t.Fatalf("stdio could not claim the task: %v", err)
			}
			next := func() heartbeatObservation {
				t.Helper()
				select {
				case heartbeat := <-observed:
					return heartbeat
				case <-ctx.Done():
					t.Fatal("stdio did not complete all heartbeat attempts")
					return heartbeatObservation{}
				}
			}
			first, replay, nextTick := next(), next(), next()
			if first.input.RequestID == "" || replay.input.RequestID != first.input.RequestID ||
				replay.input.LeaseInput != first.input.LeaseInput || !replay.until.Equal(first.until) {
				t.Fatal("automatic heartbeat did not replay the original request and lease result")
			}
			if nextTick.input.RequestID == "" || nextTick.input.RequestID == first.input.RequestID ||
				!nextTick.until.After(first.until) {
				t.Fatal("the next automatic heartbeat did not renew with a new request ID")
			}
		})
	}
}

type stdioFixtureCall struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	} `json:"params"`
}

func readStdioFixtureCall(req *http.Request) (stdioFixtureCall, bool, error) {
	var call stdioFixtureCall
	if req.Method != http.MethodPost || req.URL.Path != "/mcp" {
		return call, false, nil
	}
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return call, false, err
	}
	req.Body = io.NopCloser(bytes.NewReader(raw))
	ok := json.Unmarshal(raw, &call) == nil && call.Method == "tools/call"
	return call, ok, nil
}

func writeStdioFixtureResponse(t *testing.T, w http.ResponseWriter, response *httptest.ResponseRecorder, id json.RawMessage, failure string) {
	t.Helper()
	switch failure {
	case "lost-response":
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	case "truncated-response":
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(response.Body.Len()))
		w.WriteHeader(response.Code)
		_, _ = w.Write(response.Body.Bytes()[:10])
	case "commit-unknown":
		w.Header().Set("Content-Type", "application/json")
		fault, _ := json.Marshal(hub.Fault{Code: "COMMIT_UNKNOWN", Message: "Retry the original request."})
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0", "id": id,
			"result": &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: string(fault)}}},
		})
	default:
		for name, values := range response.Header() {
			w.Header()[name] = values
		}
		w.WriteHeader(response.Code)
		_, _ = w.Write(response.Body.Bytes())
	}
}
