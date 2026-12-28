// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runtime"
)

func TestRunnerWorkspacePreviewRequiresReusableFrozenSandbox(t *testing.T) {
	d, request, _ := runnerPreparationFixture(t)
	request.Operation = domain.RunnerWorkspaceOperationPreviewService
	if response := d.readRunnerWorkspace(t.Context(), request); response.Status != http.StatusBadRequest {
		t.Fatalf("missing preview request: %+v", response)
	}
	request.PreviewService = &domain.WorkspacePreviewServiceRequest{Operation: "start", Name: "web"}
	if response := d.readRunnerWorkspace(t.Context(), request); response.Status != http.StatusBadRequest {
		t.Fatalf("empty preview command: %+v", response)
	}
	request.PreviewService.Operation = "status"
	d.cfg.DisableRunSandboxReuse = true
	if response := d.readRunnerWorkspace(t.Context(), request); response.Status != http.StatusConflict {
		t.Fatalf("preview without sandbox reuse: %+v", response)
	}
	d.cfg.DisableRunSandboxReuse = false
	frozen := request.Sandbox
	request.Sandbox = nil
	if response := d.readRunnerWorkspace(t.Context(), request); response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "frozen run sandbox") {
		t.Fatalf("preview without frozen sandbox: %+v", response)
	}
	request.Sandbox = frozen
	gate := d.requestGate(request)
	gate.Lock()
	response := d.readRunnerWorkspace(t.Context(), request)
	gate.Unlock()
	if response.Status != http.StatusConflict || response.Code != domain.WorkspaceErrorBusy || len(d.runSandboxes) != 0 {
		t.Fatalf("preview while the workspace is held exclusively: %+v", response)
	}
}

func TestRunnerDockerWorkspaceControlsPreviewService(t *testing.T) {
	if os.Getenv("AGENTFLOW_DOCKER_SCRIPT_SMOKE") != "1" {
		t.Skip("enable the disposable Docker preview test explicitly")
	}
	t.Setenv("AGENTFLOW_ISOLATED_IMAGE", "python:3.13-alpine")
	t.Setenv("AGENTFLOW_DOCKER_NETWORK", "none")
	d, request, _ := runnerPreparationFixture(t)
	t.Cleanup(func() { d.closeAllRunSandboxes(context.Background()) })
	request.Operation = domain.RunnerWorkspaceOperationPreviewService
	request.Sandbox.Profile.Driver = domain.SandboxDriverDocker
	request.Sandbox.Dockerfile = &domain.DockerfileDefinition{Content: runtime.IsolatedDockerfile}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	control := func(operation, command, want string) {
		t.Helper()
		request.PreviewService = &domain.WorkspacePreviewServiceRequest{Operation: operation, Name: "web", Command: command}
		response := d.readRunnerWorkspace(ctx, request)
		var state domain.WorkspacePreviewServiceState
		if response.Status != http.StatusOK {
			t.Fatalf("preview %s: %+v", operation, response)
		}
		if err := json.Unmarshal(response.Payload, &state); err != nil || state.Name != "web" || state.Status != want {
			t.Fatalf("preview %s: state %+v, error %v, want %q", operation, state, err, want)
		}
	}
	control("status", "", "stopped")
	control("start", "exec sleep 120", "running")
	control("start", "exit 23", "running")
	control("status", "", "running")
	control("stop", "", "stopped")
	control("status", "", "stopped")
	if len(d.runSandboxes) != 1 {
		t.Fatalf("preview did not reuse the workspace: %d sandboxes", len(d.runSandboxes))
	}
	for _, sandbox := range d.runSandboxes {
		if sandbox.active != 0 {
			t.Fatalf("preview leaked %d sandbox references", sandbox.active)
		}
	}
}
