// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
)

func TestRunnerWorkspaceTrustedPeerRoutesOnlyCurrentWorkspaceAndLease(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	en := engine.New(s, runtime.NewManager(t.TempDir()))
	en.ConfigureControl(engine.ControlConfig{Token: "peer-fixture-token"})
	const runID, runnerID = "peer-fixture-run", "peer-fixture-runner"
	runner := domain.Runner{ID: runnerID, Name: "Peer fixture", SessionTokenHash: strings.Repeat("a", 64), Status: domain.RunnerStatusOnline}
	if err := s.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRun(domain.Run{ID: runID, Status: "succeeded", WorkspaceCleanedAt: time.Now().UTC(),
		ExecutionContext: domain.TelemetryContext{ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runnerID,
			RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared}, Nodes: map[string]*domain.NodeRun{},
	}); err != nil {
		t.Fatal(err)
	}
	lease, err := s.BeginWorkspaceRestore(runID, time.Now().UTC())
	if err != nil || lease == "" {
		t.Fatalf("claim test restore lease: %v", err)
	}
	owner, client := quietRunnerHub(), quietRunnerHub()
	conn := testRunnerConn(runnerID)
	conn.sessionHash = runner.SessionTokenHash
	registerTestConn(owner, conn)
	owner.peer = func(context.Context, string, domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
		t.Error("a relayed request attempted another peer hop")
		return domain.RunnerWorkspaceResponse{}, nil
	}
	router := gin.New()
	router.POST(runnerWorkspaceRelayPath, handleRunnerWorkspaceRelay(en, owner))
	server := httptest.NewServer(router)
	defer server.Close()
	client.peer, err = newRunnerWorkspacePeer(server.URL, en)
	if err != nil {
		t.Fatal(err)
	}
	file := domain.RunnerWorkspaceRequest{RunID: runID, Operation: domain.RunnerWorkspaceOperationFile, Path: "README.md"}
	result := requestAsync(client, runnerID, file)
	read := answerOnce(t, owner, conn, domain.RunnerWorkspaceResponse{Status: 200, Payload: json.RawMessage(`{"content":"owner socket"}`)})
	if got := <-result; got.err != nil || read.Path != file.Path || read.WorkspaceLayout != domain.RunnerWorkspaceLayoutShared {
		t.Fatalf("file was not routed through the original socket: %+v, %v", read, got.err)
	}
	restore := domain.RunnerWorkspaceRequest{RunID: runID, Operation: domain.RunnerWorkspaceOperationRestore, CheckpointLease: "stale"}
	if got := <-requestAsync(client, runnerID, restore); got.err == nil || !strings.Contains(got.err.Error(), "lease is no longer current") {
		t.Fatalf("stale lease reached the remote Runner: %v", got.err)
	}
	restore.CheckpointLease = lease
	result = requestAsync(client, runnerID, restore)
	relayed := answerOnce(t, owner, conn, domain.RunnerWorkspaceResponse{Status: 200, Payload: json.RawMessage(`{"restored":true}`)})
	if got := <-result; got.err != nil || relayed.CheckpointLease != "" || relayed.Operation != restore.Operation {
		t.Fatalf("authorized restore did not keep its lease in the API tier: %+v, %v", relayed, got.err)
	}
	file.WorkspaceRunID = "some-other-run"
	if got := <-requestAsync(client, runnerID, file); got.err == nil || !strings.Contains(got.err.Error(), "not bound") {
		t.Fatalf("foreign workspace override was accepted: %v", got.err)
	}
	file.WorkspaceRunID = ""
	runner.SessionTokenHash = strings.Repeat("b", 64)
	if err := s.RegisterRunner(runner, true); err != nil {
		t.Fatal(err)
	}
	if got := <-requestAsync(client, runnerID, file); got.err == nil || !strings.Contains(got.err.Error(), "session is no longer current") {
		t.Fatalf("a rotated websocket session remained authorized: %v", got.err)
	}
	select {
	case message := <-conn.send:
		t.Fatalf("a denied request reached the socket: %s", message.Type)
	default:
	}
}

func TestRunnerWorkspaceTrustedPeerNeverReplaysSentOperationOrFollowsRedirect(t *testing.T) {
	hub := quietRunnerHub()
	var forwards atomic.Int32
	hub.peer = func(context.Context, string, domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
		forwards.Add(1)
		return domain.RunnerWorkspaceResponse{Status: 200}, nil
	}
	conn := testRunnerConn("peer-local")
	registerTestConn(hub, conn)
	req := domain.RunnerWorkspaceRequest{RunID: "fixture", Operation: domain.RunnerWorkspaceOperationRestore}
	result := requestAsync(hub, conn.runnerID, req)
	select {
	case <-conn.send:
		conn.close()
	case <-time.After(3 * time.Second):
		t.Fatal("the local operation was not sent")
	}
	if got := <-result; !errors.Is(got.err, errRunnerWorkspaceUnavailable) || forwards.Load() != 0 {
		t.Fatalf("ambiguous local response was replayed: %v, calls=%d", got.err, forwards.Load())
	}
	if got := <-requestAsync(hub, conn.runnerID, req); got.err != nil || forwards.Load() != 1 {
		t.Fatalf("new request without a local socket did not use the peer: %v", got.err)
	}

	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Add(1) }))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	en := relayTestEngine(t)
	en.ConfigureControl(engine.ControlConfig{Token: "peer-fixture-token"})
	for _, invalid := range []string{"/internal", "ftp://localhost", "http://actor@localhost", "http://localhost/other", "http://localhost?x=1", "http://localhost/#"} {
		if _, err := newRunnerWorkspacePeer(invalid, en); err == nil {
			t.Fatalf("invalid peer origin accepted: %q", invalid)
		}
	}
	peer, err := newRunnerWorkspacePeer(origin.URL, en)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := peer(ctx, conn.runnerID, req); err == nil || redirected.Load() != 0 {
		t.Fatalf("peer credential crossed an HTTP redirect: %v, calls=%d", err, redirected.Load())
	}
}
