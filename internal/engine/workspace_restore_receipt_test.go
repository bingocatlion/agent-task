// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
)

func TestFixedWorkspaceRestoreRequiresConfirmedRemoteResult(t *testing.T) {
	worker, api, id := remoteWorkspaceRestoreFixture(t, "sqlite")
	api.fixedRunnerRuntime = true
	run, _ := worker.repo.RunState(id)
	run.ExecutionContext.ExecutionMode, run.ExecutionContext.ExecutionRunnerID = domain.ExecutionModeRunner, "receipt-fixture"
	if err := worker.repo.PutRun(run); err != nil {
		t.Fatal(err)
	}
	var phase, restores atomic.Int32
	root := worker.RunWorkspace(id)
	api.WorkspaceCheckpointTransport = func(_ context.Context, _ domain.Run, req domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
		if req.Operation == domain.RunnerWorkspaceOperationCheckpointStatus {
			if phase.Load() == 0 {
				return domain.RunnerWorkspaceResponse{Status: http.StatusOK, Payload: json.RawMessage(`{}`)}, nil
			}
			return runtime.WorkspaceCheckpointStatus(root), nil
		}
		if req.Operation != domain.RunnerWorkspaceOperationRestore {
			return domain.RunnerWorkspaceResponse{Status: http.StatusBadRequest}, nil
		}
		restores.Add(1)
		if phase.Load() == 1 {
			return domain.RunnerWorkspaceResponse{Status: http.StatusOK, Payload: json.RawMessage(`{}`)}, nil
		}
		if err := runtime.RestoreWorkspaceCheckpoint(root, req.Checkpoint); err != nil {
			return domain.RunnerWorkspaceResponse{}, err
		}
		return domain.RunnerWorkspaceResponse{Status: http.StatusOK, Payload: json.RawMessage(`{"restored":true}`)}, nil
	}
	for step, reason := range []string{"did not confirm the workspace state", "did not confirm the workspace restore"} {
		phase.Store(int32(step))
		if _, err := api.StartWorkspaceRestore(id); err != nil {
			t.Fatal(err)
		}
		if state := awaitWorkspaceRestore(t, api, id); state.Status != "failed" || !strings.Contains(state.Error, reason) {
			t.Fatalf("remote success without evidence became ready at step %d: %+v", step, state)
		}
		current, _ := worker.repo.RunState(id)
		if current.WorkspaceCleanedAt.IsZero() || restores.Load() != int32(step) {
			t.Fatalf("failed restore changed the workspace placement at step %d", step)
		}
	}
	phase.Store(2)
	if _, err := api.StartWorkspaceRestore(id); err != nil {
		t.Fatal(err)
	}
	if state := awaitWorkspaceRestore(t, api, id); state.Status != "ready" || restores.Load() != 2 {
		t.Fatalf("confirmed restore did not become ready: %+v", state)
	}
	if data, err := os.ReadFile(filepath.Join(root, "README.md")); err != nil || string(data) != "saved changes" {
		t.Fatalf("restore did not return the original bytes: %v", err)
	}
}

func TestFixedWorkspaceRestoreChecksLeaseBeforeLocalOrServiceRPC(t *testing.T) {
	worker, api, id := remoteWorkspaceRestoreFixture(t, "sqlite")
	api.fixedRunnerRuntime = true
	run, _ := worker.repo.RunState(id)
	run.ExecutionContext.ExecutionMode, run.ExecutionContext.ExecutionRunnerID = domain.ExecutionModeRunner, "receipt-fixture"
	if err := worker.repo.PutRun(run); err != nil {
		t.Fatal(err)
	}
	token, err := worker.repo.BeginWorkspaceRestore(id, time.Now().UTC())
	if err != nil || token == "" {
		t.Fatalf("claim restore lease: %v", err)
	}
	calls := 0
	api.WorkspaceCheckpointTransport = func(_ context.Context, _ domain.Run, req domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
		calls++
		if req.CheckpointLease != token {
			t.Fatal("transport received a request without the current authority")
		}
		return domain.RunnerWorkspaceResponse{Status: http.StatusOK}, nil
	}
	post := func(req domain.RunnerWorkspaceRequest) int {
		t.Helper()
		body, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/internal/workspace-checkpoint", bytes.NewReader(body))
		request.Header.Set(ControlTokenHeader, api.controlToken)
		recorder := httptest.NewRecorder()
		api.HandleWorkspaceCheckpoint(recorder, request)
		return recorder.Code
	}
	for _, operation := range []string{domain.RunnerWorkspaceOperationRestore, domain.RunnerWorkspaceOperationCheckpointUpload,
		domain.RunnerWorkspaceOperationCheckpointAppend, domain.RunnerWorkspaceOperationCheckpointCommit} {
		request := domain.RunnerWorkspaceRequest{RunID: id, Operation: operation, CheckpointLease: "obsolete-token"}
		if _, err := api.requestWorkspaceCheckpoint(t.Context(), run, request); !errors.Is(err, runstore.ErrWorkspaceInUse) {
			t.Fatalf("local %s reached the Runner without a live lease: %v", operation, err)
		}
		if code := post(request); code != http.StatusConflict {
			t.Fatalf("service %s accepted stale authority: HTTP %d", operation, code)
		}
	}
	if calls != 0 {
		t.Fatal("a denied operation reached the Runner")
	}
	request := domain.RunnerWorkspaceRequest{RunID: id, Operation: domain.RunnerWorkspaceOperationRestore}
	if _, err := api.requestWorkspaceCheckpoint(WithConversationWorkspaceToken(t.Context(), token, id), run, request); err != nil {
		t.Fatalf("local restore with current authority: %v", err)
	}
	request.CheckpointLease = token
	if code := post(request); code != http.StatusOK || calls != 2 {
		t.Fatalf("service restore with current authority: HTTP %d, calls=%d", code, calls)
	}
	if err := worker.repo.FinishWorkspaceRestore(id, token, time.Now().UTC(), "fixture complete"); err != nil {
		t.Fatal(err)
	}
	if code := post(request); code != http.StatusConflict || calls != 2 {
		t.Fatalf("a spent lease was reused: HTTP %d, calls=%d", code, calls)
	}
}
