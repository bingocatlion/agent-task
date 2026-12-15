// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"
)

func TestMongoExecutionBinaryRestoresRunnerCheckpointThroughPeerAPI(t *testing.T) {
	executionBin, runnerBin := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN")
	if executionBin == "" || runnerBin == "" {
		t.Skip("provide the built execution and Runner binaries")
	}
	_, db := newHTTPMongoExecutionDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	uri := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	env := executionBinaryTestEnv(
		"AGENTFLOW_SESSION_SECRET=portable-mongo-workspace-fixture-session", "AGENTFLOW_ALLOW_SIGNUP=true",
		"AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_DRAIN_TIMEOUT=5s", "AGENTFLOW_BOT_WORKERS_ENABLED=false",
		"AGENTFLOW_CONTROL_TOKEN=portable-mongo-workspace-fixture-control",
		"MANTIS_EXECUTION_MONGODB_DATABASE="+db.Name(), "MANTIS_EXECUTION_MONGODB_URI="+uri,
		"MANTIS_EXECUTION_MONGODB_MIGRATION_URI="+uri,
	)
	initialize := exec.CommandContext(ctx, executionBin, "-db-driver", "mongodb", "-db-action", "init")
	initialize.Dir, initialize.Env = root, env
	if output, err := initialize.CombinedOutput(); err != nil {
		t.Fatalf("initialize MongoDB execution catalog: %v\n%s", err, output)
	}
	start := func(name, role string, settings []string) string {
		t.Helper()
		process := startMongoFixtureProcess(t, root, name, executionBin, settings,
			"-db-driver", "mongodb", "-role", role, "-addr", "127.0.0.1:0", "-workspaces", filepath.Join(root, name+"-workspaces"))
		return executionProcessURL(t, ctx, process)
	}
	primary := start("checkpoint-api", "api", env)
	peer := start("restore-api", "api", append(slices.Clone(env), "AGENTFLOW_RUNNER_WORKSPACE_PEER_URL="+primary))
	start("checkpoint-worker", "worker", append(slices.Clone(env), "AGENTFLOW_API_URL="+primary))
	call := mongoExecutionHTTPCall(t, ctx)
	call(peer, http.MethodGet, "/api/health", nil, nil, http.StatusOK, nil)
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User domain.User }
		session := call(primary, http.MethodPost, "/api/auth/register", map[string]string{"login": login,
			"password": "portable-workspace-fixture-password"}, nil, http.StatusOK, &result)
		if session == nil || result.User.ID <= 0 {
			t.Fatalf("registration did not persist %q", login)
		}
		return session, result.User.ID
	}
	owner, ownerID := register("checkpoint-owner")
	viewer, viewerID := register("checkpoint-viewer")
	outsider, _ := register("checkpoint-outsider")
	const projectID, workflowID, sandboxID = "checkpoint-project", "checkpoint-flow", "checkpoint-native"
	call(primary, http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Portable workspace", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}, owner, http.StatusOK, nil)
	call(primary, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Native workspace", ProjectID: projectID,
		Driver: domain.SandboxDriverNative,
	}, owner, http.StatusOK, nil)
	const file = "checkpoint-proof.txt"
	const archiveFile = "checkpoint-large.bin"
	const proof = "original Runner checkpoint proof\n"
	call(primary, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflowID, Name: "Checkpoint review",
		ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "create", Name: "Create checkpoint proof", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
				Script: "set -eu\nprintf '%s\\n' '" + strings.TrimSuffix(proof, "\n") + "' > " + file +
					"\n/bin/dd if=/dev/urandom of=" + archiveFile + " bs=1048576 count=6"},
			{ID: "gate", Name: "Review", Type: "approval"},
		},
		Edges: []domain.WorkflowEdge{{ID: "checkpoint-gate", Source: "create", Target: "gate", When: "success"}},
	}, owner, http.StatusOK, nil)
	var binding struct{ Code string }
	call(primary, http.MethodPost, "/api/runners/bind-codes", map[string]any{}, owner, http.StatusOK, &binding)
	if binding.Code == "" {
		t.Fatal("runner binding code was empty")
	}
	statePath, runnerDir := filepath.Join(root, "runner.json"), filepath.Join(root, "runner-work")
	runner := startMongoFixtureProcess(t, root, "checkpoint-runner", runnerBin,
		executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN="+binding.Code),
		"-server", primary, "-name", "checkpoint-runner", "-state", statePath, "-workspace", runnerDir,
		"-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
	var machine struct{ RunnerID string }
	awaitMongoWorkbench(t, ctx, "Runner registration through primary API", func() bool {
		runner.requireRunning(t)
		data, err := os.ReadFile(statePath)
		return err == nil && json.Unmarshal(data, &machine) == nil && machine.RunnerID != ""
	})
	call(primary, http.MethodPut, "/api/runners/"+machine.RunnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)

	var run domain.Run
	call(primary, http.MethodPost, "/api/runs/dispatch", map[string]any{"workflowId": workflowID, "projectId": projectID,
		"runnerId": machine.RunnerID, "dispatchKey": "workspace-checkpoint", "input": "preserve original Runner file",
	}, owner, http.StatusCreated, &run)
	if run.ID == "" {
		t.Fatal("dispatch did not return an original run")
	}
	path := "/api/runs/" + run.ID
	awaitMongoWorkbench(t, ctx, "Runner generating original file and reaching approval", func() bool {
		runner.requireRunning(t)
		call(primary, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
		if domain.TerminalRunStatus(run.Status) {
			t.Fatalf("fixture run became terminal before approval: %s", run.Status)
		}
		return run.Nodes["gate"] != nil && run.Nodes["gate"].Status == "waiting_approval"
	})
	expected := sha256.Sum256([]byte(proof))
	checkout := filepath.Join(runnerDir, "runs", run.ID, "workspace")
	largeOriginal, err := os.ReadFile(filepath.Join(checkout, archiveFile))
	if err != nil || len(largeOriginal) != 6<<20 {
		t.Fatalf("native Runner did not create the complete multi-chunk fixture: %v", err)
	}
	expectedLarge := sha256.Sum256(largeOriginal)
	verifyOriginalFile := func(base string) {
		t.Helper()
		var value struct{ Content string }
		call(base, http.MethodGet, path+"/workspace/file?path="+url.QueryEscape(file), nil, viewer, http.StatusOK, &value)
		if got := sha256.Sum256([]byte(value.Content)); got != expected {
			t.Fatalf("Runner workspace digest = %x, want %x", got, expected)
		}
	}
	verifyOriginalFile(primary)
	call(primary, http.MethodPost, path+"/workspace/restore", nil, owner, http.StatusOK, nil)
	store, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, found := store.WorkspaceCheckpoint(run.ID)
	if !found || checkpoint.SavedAt == nil || checkpoint.ArchiveID == "" || checkpoint.SHA256 == "" || checkpoint.ArchiveChunks < 2 || checkpoint.LeaseToken != "" {
		t.Fatal("the actual Runner did not publish a complete checkpoint")
	}
	runnerStore, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}

	gate := run.Nodes["gate"]
	call(primary, http.MethodPost, path+"/approve", domain.HumanDecision{NodeID: "gate", Expected: &domain.NodeDecisionExpectation{
		Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount,
	}}, owner, http.StatusOK, nil)
	awaitMongoWorkbench(t, ctx, "Runner and separate Worker finishing ordinary terminal workspace cleanup", func() bool {
		_, statErr := os.Stat(checkout)
		current, exists := store.RunState(run.ID)
		cleanup, found := runnerStore.RunnerTask("rt-cleanup-" + run.ID)
		return exists && current.Status == "succeeded" && !current.WorkspaceCleanedAt.IsZero() &&
			found && cleanup.Status == domain.RunnerTaskSuccess && os.IsNotExist(statErr)
	})
	call(peer, http.MethodGet, path+"/workspace/file?path="+url.QueryEscape(file), nil, outsider, http.StatusForbidden, nil)
	call(peer, http.MethodPost, path+"/workspace/restore", nil, viewer, http.StatusForbidden, nil)
	call(peer, http.MethodGet, path+"/workspace/file?path="+url.QueryEscape(file), nil, viewer, http.StatusGone, nil)

	// The Runner keeps its socket to the primary. The second API authorizes
	// the user, dispatches the restore through the peer and owns its DB lease.
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, peer+path+"/workspace/restore", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Origin", peer)
	request.Header.Set("Prefer", "respond-async")
	request.AddCookie(owner)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 16<<10))
	_ = response.Body.Close()
	if err != nil || response.StatusCode != http.StatusAccepted || response.Header.Get("Preference-Applied") != "respond-async" {
		t.Fatalf("peer API restore returned %d: %s (%v)", response.StatusCode, body, err)
	}
	if strings.Contains(string(body), checkpoint.ArchiveID) {
		t.Fatal("restore acknowledgement exposed a storage identifier")
	}
	var state domain.WorkspaceRestoreStatus
	awaitMongoWorkbench(t, ctx, "other API reading the shared restore outcome", func() bool {
		call(primary, http.MethodGet, path+"/workspace/restore", nil, viewer, http.StatusOK, &state)
		if state.Status == "failed" {
			t.Fatalf("durable restore failed: %s", state.Error)
		}
		return state.Status == "ready"
	})
	verifyOriginalFile(peer)
	restored, err := os.ReadFile(filepath.Join(checkout, file))
	if err != nil || sha256.Sum256(restored) != expected {
		t.Fatalf("restored Runner file did not match the original digest: %v", err)
	}
	largeRestored, err := os.ReadFile(filepath.Join(checkout, archiveFile))
	if err != nil || sha256.Sum256(largeRestored) != expectedLarge {
		t.Fatalf("restored multi-chunk Runner file did not match the original digest: %v", err)
	}
	final, exists := store.WorkspaceCheckpoint(run.ID)
	if !exists || final.SHA256 != checkpoint.SHA256 || final.LeaseToken != "" || final.RestoreStatus != "ready" {
		t.Fatal("restoring through the peer did not retain the exact checkpoint and finish its lease")
	}
	if claimed, err := store.ClaimRunWorkspaceCleanup(run.ID, time.Now().UTC()); err != nil || claimed {
		t.Fatalf("restored workspace must survive the next cleanup sweep: claimed=%t, err=%v", claimed, err)
	}
	t.Logf("MongoDB run %s restored through the other API, checkpoint SHA-256 %s, %d chunks, file SHA-256 %x, large file SHA-256 %x",
		run.ID, final.SHA256, final.ArchiveChunks, expected, expectedLarge)
}
