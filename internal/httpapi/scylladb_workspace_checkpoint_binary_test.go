// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/runstore/scylladb"
)

func TestScyllaExecutionBinaryRestoresNativeRunnerCheckpoint(t *testing.T) {
	testScyllaExecutionBinaryNativeWorkspace(t, false, false)
}

func TestScyllaExecutionBinaryRelaysNativeRunnerCheckpoint(t *testing.T) {
	testScyllaExecutionBinaryNativeWorkspace(t, true, false)
}

func TestScyllaExecutionBinaryReworksNativeRunnerCheckpoint(t *testing.T) {
	testScyllaExecutionBinaryNativeWorkspace(t, true, true)
}

func testScyllaExecutionBinaryNativeWorkspace(t *testing.T, peer, rework bool) {
	t.Helper()
	executionBin, runnerBin := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN")
	if executionBin == "" || runnerBin == "" {
		t.Skip("provide the built execution and Runner binaries")
	}
	_, session, _, keyspace := newScyllaHTTPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	root := t.TempDir()
	const peerToken = "synthetic-scylla-checkpoint-peer-token"
	settings := []string{"AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true"}
	if peer {
		settings = append(settings, "AGENTFLOW_CONTROL_TOKEN="+peerToken)
	}
	start := func(name, role string, env ...string) mongoFixtureProcess {
		t.Helper()
		return startMongoFixtureProcess(t, root, name, executionBin, scyllaBinaryEnv(keyspace, append(settings, env...)...),
			"-db-driver=scylladb", "-role="+role, "-addr=127.0.0.1:0")
	}
	primary := executionProcessURL(t, ctx, start("scylla-checkpoint-api", "api"))
	var peerSettings []string
	if peer {
		peerSettings = append(peerSettings, "AGENTFLOW_RUNNER_WORKSPACE_PEER_URL="+primary)
	}
	observer := executionProcessURL(t, ctx, start("scylla-checkpoint-observer", "api", peerSettings...))
	workspaceAPI, statusAPI := primary, observer
	if peer {
		// The Runner below still registers with primary only. All workspace
		// operations on observer must use the configured peer.
		workspaceAPI, statusAPI = observer, primary
	}
	worker := start("scylla-checkpoint-worker", "worker")
	call := mongoExecutionHTTPCall(t, ctx)
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User domain.User }
		cookie := call(primary, http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": "scylla-checkpoint-fixture-only"}, nil, http.StatusOK, &result)
		if cookie == nil || result.User.ID <= 0 {
			t.Fatalf("registration failed for %s", login)
		}
		return cookie, result.User.ID
	}
	owner, ownerID := register("checkpoint-owner")
	viewer, viewerID := register("checkpoint-viewer")
	outsider, outsiderID := register("checkpoint-outsider")
	const projectID, workflowID, sandboxID = "scylla-checkpoint", "checkpoint-flow", "checkpoint-native"
	call(primary, http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Native Runner checkpoint", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: viewerID, Role: domain.ProjectRoleViewer}}}, owner, http.StatusOK, nil)
	call(primary, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Native checkpoint", ProjectID: projectID,
		Driver: domain.SandboxDriverNative}, owner, http.StatusOK, nil)
	const file, proof, dataFile = "proof.txt", "original workspace contents", "random.bin"
	workflow := domain.WorkflowDefinition{ID: workflowID, Name: "Approve with checkpoint", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "generate", Name: "Generate", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
				Script: "set -eu\nprintf '%s' '" + proof + "' > " + file + "\n/bin/dd if=/dev/urandom of=" + dataFile + " bs=1048576 count=10"},
			{ID: "gate", Name: "Review", Type: "approval"},
		}, Edges: []domain.WorkflowEdge{{ID: "generated-review", Source: "generate", Target: "gate", When: "success"}},
	}
	wantProof := proof
	if rework {
		workflow.Nodes[1].RejectTo, workflow.Nodes[1].MaxReworks = "generate", 1
		// The resumed script must see both files from the original workspace.
		// Keep the large file unchanged so its hash proves continuity through restore.
		workflow.Nodes[0].Script = "set -eu\nif [ -f proof.txt ]; then\n  test -f random.bin\n  printf ' reworked' >> proof.txt\nelse\n" + workflow.Nodes[0].Script + "\nfi"
		wantProof += " reworked"
	}
	call(primary, http.MethodPut, "/api/workflows", workflow, owner, http.StatusOK, nil)
	call(primary, http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)
	var bind struct{ Code string }
	call(primary, http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &bind)
	accounts, err := scylladb.OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := scylladb.OpenRunnersRepo(ctx, session, keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := scylladb.OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runner, runnerID := startBoundScyllaNativeRunner(t, ctx, runnerBin, primary, bind.Code, runners, ownerID)
	call(primary, http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	var run domain.Run
	const dispatchKey = "native-workspace-checkpoint"
	call(primary, http.MethodPost, "/api/runs/dispatch", map[string]string{"projectId": projectID, "workflowId": workflowID,
		"runnerId": runnerID, "dispatchKey": dispatchKey, "input": "keep original workspace files"}, owner, http.StatusCreated, &run)
	path := "/api/runs/" + run.ID
	awaitMongoWorkbench(t, ctx, "native script waiting on original approval gate", func() bool {
		runner.requireRunning(t)
		worker.requireRunning(t)
		call(observer, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
		if run.Status == "failed" || run.Status == "cancelled" {
			t.Fatalf("native script failed: %+v", run.Nodes["generate"])
		}
		return run.Status == "waiting" && run.Nodes["gate"] != nil && run.Nodes["gate"].Status == "waiting_approval"
	})
	workspace := filepath.Join(filepath.Dir(runner.logPath), "workspace", "runs", run.ID, "workspace")
	original, err := os.ReadFile(filepath.Join(workspace, dataFile))
	if err != nil || len(original) != 10<<20 {
		t.Fatalf("native Runner did not create original random file: %v", err)
	}
	expected := sha256.Sum256(original)
	checkpoint, restore := path+"/workspace/checkpoint", path+"/workspace/restore"
	call(workspaceAPI, http.MethodPost, checkpoint, nil, viewer, http.StatusForbidden, nil)
	call(workspaceAPI, http.MethodGet, checkpoint, nil, outsider, http.StatusForbidden, nil)
	call(workspaceAPI, http.MethodPost, restore, nil, owner, http.StatusConflict, nil)
	if peer {
		tasks, err := scylladb.OpenRunnerTasksRepo(ctx, session, keyspace, runners)
		if err != nil {
			t.Fatal(err)
		}
		lease, err := runs.BeginNativeWorkspaceCheckpoint(ctx, run.ID, scylladb.NativeWorkspaceCapture, tasks)
		if err != nil {
			t.Fatal(err)
		}
		assertScyllaWorkspaceCaptureBusy(t, ctx, workspaceAPI, checkpoint, owner)
		current, leaseProject, err := runs.ResolveNativeWorkspaceCheckpointLease(ctx, run.ID, lease.ID, lease.Generation, scylladb.NativeWorkspaceCapture)
		if err != nil || current != lease || leaseProject != projectID {
			t.Fatalf("concurrent capture changed the active lease: %v", err)
		}
		probe := map[string]any{"actorId": ownerID, "runId": run.ID, "operation": domain.RunnerWorkspaceOperationCheckpointExport,
			"leaseId": lease.ID.String(), "generation": lease.Generation}
		assertScyllaWorkspacePeerResponse(t, ctx, primary, "incorrect-peer-token", probe, http.StatusUnauthorized)
		probe["runnerId"] = runnerID // Routing fields are never accepted from the peer.
		assertScyllaWorkspacePeerResponse(t, ctx, primary, peerToken, probe, http.StatusBadRequest)
		delete(probe, "runnerId")
		for _, userID := range []int64{viewerID, outsiderID} {
			probe["actorId"] = userID
			assertScyllaWorkspacePeerResponse(t, ctx, primary, peerToken, probe, http.StatusForbidden)
		}
		if _, err := runs.FinishNativeWorkspaceCheckpoint(ctx, run.ID, lease, nil, errors.New("fixture retires its negative-test lease")); err != nil {
			t.Fatal(err)
		}
		probe["actorId"] = ownerID
		assertScyllaWorkspacePeerResponse(t, ctx, primary, peerToken, probe, http.StatusConflict)
	}
	call(workspaceAPI, http.MethodPost, checkpoint, nil, owner, http.StatusOK, nil)
	stored, found, err := runs.ReadNativeWorkspaceCheckpoint(ctx, run.ID)
	if err != nil || !found || stored.Status != "saved" || stored.SavedAt == nil || stored.Archive == nil || stored.Archive.Size < 10<<20 {
		t.Fatalf("capture did not publish the durable original archive: %+v (%v)", stored, err)
	}
	var replay scylladb.NativeWorkspaceCheckpoint
	call(statusAPI, http.MethodPost, checkpoint, nil, owner, http.StatusOK, &replay)
	if replay.Status != "saved" || replay.SavedAt == nil || !replay.SavedAt.Equal(*stored.SavedAt) {
		t.Fatalf("capture replay through the other API did not return the original saved checkpoint: %+v", replay)
	}
	afterReplay, found, err := runs.ReadNativeWorkspaceCheckpoint(ctx, run.ID)
	if err != nil || !found || afterReplay.Archive == nil || *afterReplay.Archive != *stored.Archive || afterReplay.Generation != stored.Generation {
		t.Fatalf("capture replay changed the durable archive or generation: %v", err)
	}
	if peer {
		var chunkRun string
		var secondBucket []byte
		q := `SELECT run_id,data FROM "` + keyspace + `".mantis_execution_workspace_checkpoint_chunks WHERE archive_id=? AND bucket=1 AND chunk_index=8`
		if err := session.QueryWithContext(ctx, q, stored.Archive.ID).Scan(&chunkRun, &secondBucket); err != nil || chunkRun != run.ID || len(secondBucket) != 1<<20 {
			t.Fatalf("relayed archive did not spill into the bound second bucket: %v", err)
		}
	}
	var shared scylladb.NativeWorkspaceCheckpoint
	call(statusAPI, http.MethodGet, checkpoint, nil, viewer, http.StatusOK, &shared)
	if shared.Status != "saved" || shared.SavedAt == nil || shared.Archive != nil || shared.RunnerID != "" {
		t.Fatalf("other API did not return scoped checkpoint status: %+v", shared)
	}
	if rework {
		initial, ok, err := runs.ReadFixedRunAdmission(ctx, run.ID)
		if err != nil || !ok || initial.State != scylladb.FixedAdmissionHeld || initial.RunnerID != runnerID {
			t.Fatalf("first checkpoint lacks original ticket %v", err)
		}
		req := domain.RejectRequest{NodeID: "gate", TargetID: "generate", Reason: "preserve original files", Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
		call(observer, http.MethodPost, path+"/reject", req, owner, http.StatusOK, nil)
		awaitMongoWorkbench(t, ctx, "original Runner waiting on second approval", func() bool {
			runner.requireRunning(t)
			worker.requireRunning(t)
			var current domain.Run
			call(primary, http.MethodGet, path, nil, viewer, http.StatusOK, &current)
			if current.Status == "failed" || current.Status == "cancelled" {
				t.Fatalf("returned script failed %+v", current.Nodes["generate"])
			}
			if current.Status != "waiting" || current.Nodes["gate"] == nil || current.Nodes["gate"].Attempt != 2 {
				return false
			}
			run = current
			return true
		})
		current, ok, err := runs.ReadFixedRunAdmission(ctx, run.ID)
		if err != nil || !ok || current.Ticket != initial.Ticket || current.RunnerID != runnerID || run.Nodes["generate"].ReworkCount != 1 {
			t.Fatalf("rework lost original ticket or Runner %v", err)
		}
		call(primary, http.MethodPost, path+"/reject", req, owner, http.StatusConflict, nil)
		var idle scylladb.NativeWorkspaceCheckpoint
		call(statusAPI, http.MethodGet, checkpoint, nil, viewer, http.StatusOK, &idle)
		if idle.Status != "idle" || idle.SavedAt != nil || !idle.CanCapture || idle.Restorable {
			t.Fatalf("rejected checkpoint leaked into new gate %+v", idle)
		}
		call(workspaceAPI, http.MethodPost, checkpoint, nil, owner, http.StatusOK, nil)
		replacement, ok, err := runs.ReadNativeWorkspaceCheckpoint(ctx, run.ID)
		if err != nil || !ok || replacement.Status != "saved" || replacement.SavedAt == nil || replacement.Archive == nil || replacement.Archive.ID == stored.Archive.ID || replacement.Generation <= stored.Generation || replacement.Archive.SHA256 == stored.Archive.SHA256 {
			t.Fatalf("missing successor checkpoint %v", err)
		}
		stored = replacement
	}
	gate := run.Nodes["gate"]
	decision := domain.HumanDecision{NodeID: gate.NodeID, Expected: &domain.NodeDecisionExpectation{Status: gate.Status,
		Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}
	call(observer, http.MethodPost, path+"/approve", decision, owner, http.StatusOK, nil)
	var settled struct {
		ID              string
		DispatchSettled bool
	}
	awaitMongoWorkbench(t, ctx, "original Runner cleanup verified and admission released", func() bool {
		_, statErr := os.Stat(workspace)
		call(observer, http.MethodGet, "/api/runs/by-dispatch-key/"+dispatchKey+"?projectId="+projectID, nil, viewer, http.StatusOK, &settled)
		return os.IsNotExist(statErr) && settled.ID == run.ID && settled.DispatchSettled
	})
	call(observer, http.MethodGet, checkpoint, nil, viewer, http.StatusOK, &shared)
	if !shared.Restorable {
		t.Fatalf("verified cleanup did not make the snapshot restorable: %+v", shared)
	}
	var readiness struct {
		Available         bool
		ReadOnly          bool
		Restorable        bool
		CheckpointSavedAt *time.Time
	}
	call(workspaceAPI, http.MethodGet, path+"/workspace", nil, viewer, http.StatusOK, &readiness)
	if readiness.Available || !readiness.ReadOnly || !readiness.Restorable || readiness.CheckpointSavedAt == nil || !readiness.CheckpointSavedAt.Equal(*stored.SavedAt) {
		t.Fatalf("the archived workspace must report the original checkpoint before restore: %+v", readiness)
	}
	call(workspaceAPI, http.MethodGet, path+"/workspace/file?path="+file, nil, viewer, http.StatusConflict, nil)
	call(workspaceAPI, http.MethodPost, restore, nil, viewer, http.StatusForbidden, nil)
	if rework {
		var restored struct {
			Restored         bool
			WorkspaceRestore scylladb.NativeWorkspaceCheckpoint
		}
		call(workspaceAPI, http.MethodPost, restore, nil, owner, http.StatusOK, &restored)
		if !restored.Restored || restored.WorkspaceRestore.Status != "ready" || restored.WorkspaceRestore.RestoredAt == nil {
			t.Fatalf("synchronous restore did not acknowledge the committed restore receipt: %+v", restored)
		}
	} else {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, workspaceAPI+restore, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Origin", workspaceAPI)
		request.Header.Set("Prefer", "respond-async")
		request.AddCookie(owner)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var accepted struct{ WorkspaceRestore domain.WorkspaceRestoreStatus }
		err = json.NewDecoder(response.Body).Decode(&accepted)
		_ = response.Body.Close()
		if err != nil || response.StatusCode != http.StatusAccepted || response.Header.Get("Preference-Applied") != "respond-async" || accepted.WorkspaceRestore.Status != "restoring" {
			t.Fatalf("async restore response %d did not acknowledge the durable lease: %v", response.StatusCode, err)
		}
	}
	awaitMongoWorkbench(t, ctx, "observer reads the completed original restore", func() bool {
		call(statusAPI, http.MethodGet, restore, nil, viewer, http.StatusOK, &shared)
		if shared.Status == "failed" {
			t.Fatalf("native restore failed: %s", shared.Error)
		}
		return shared.Status == "ready" && shared.RestoredAt != nil
	})
	call(workspaceAPI, http.MethodPost, restore, nil, owner, http.StatusOK, nil)
	var ready struct {
		ReadOnly          bool
		CheckpointSavedAt *time.Time
	}
	call(workspaceAPI, http.MethodGet, path+"/workspace", nil, viewer, http.StatusOK, &ready)
	if !ready.ReadOnly || ready.CheckpointSavedAt == nil || !ready.CheckpointSavedAt.Equal(*stored.SavedAt) {
		t.Fatalf("restored workspace must stay read-only and identify its checkpoint: %+v", ready)
	}
	call(workspaceAPI, http.MethodGet, path+"/workspace/file?path="+file, nil, outsider, http.StatusForbidden, nil)
	var read struct{ Content string }
	call(workspaceAPI, http.MethodGet, path+"/workspace/file?path="+file, nil, viewer, http.StatusOK, &read)
	if read.Content != wantProof {
		t.Fatalf("restored Runner file = %q", read.Content)
	}
	if peer {
		var tree struct {
			Entries []struct {
				Path string
				Size int64
			}
			Truncated bool
		}
		call(workspaceAPI, http.MethodGet, path+"/workspace/tree", nil, viewer, http.StatusOK, &tree)
		found := false
		for _, entry := range tree.Entries {
			if entry.Path == dataFile && entry.Size == 10<<20 {
				found = true
			}
		}
		if !found || tree.Truncated {
			t.Fatalf("relayed restored tree is incomplete: %+v", tree)
		}
	}
	restored, err := os.ReadFile(filepath.Join(workspace, dataFile))
	if err != nil || len(restored) != len(original) || sha256.Sum256(restored) != expected {
		t.Fatalf("restored multi-bucket data differs from the original file: %v", err)
	}
	final, _, err := runs.ReadNativeWorkspaceCheckpoint(ctx, run.ID)
	if err != nil || final.Archive == nil || *final.Archive != *stored.Archive || final.Status != "ready" {
		t.Fatalf("restore changed the authoritative archive coordinates: %+v (%v)", final, err)
	}
	call(observer, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
	admission, found, err := runs.ReadFixedRunAdmission(ctx, run.ID)
	if err != nil || !found || admission.State != scylladb.FixedAdmissionReleased || run.Status != "succeeded" ||
		run.Nodes["gate"].Approval == nil || run.Nodes["gate"].Approval.UserID != ownerID {
		t.Fatalf("restoring the workspace changed original approval or admission: %+v (%v)", admission, err)
	}
	if harness := os.Getenv("MANTIS_EXECUTION_CAPACITY_HARNESS"); !peer && harness != "" {
		testScyllaExecutionCapacitySmoke(t, ctx, harness, primary, projectID, workflowID, runnerID, owner)
	}
	call(primary, http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", map[string][]string{"projectIds": {}}, owner, http.StatusOK, nil)
	call(workspaceAPI, http.MethodGet, path+"/workspace/file?path="+file, nil, viewer, http.StatusConflict, nil)
	call(statusAPI, http.MethodGet, restore, nil, viewer, http.StatusOK, &shared)
	if shared.Status != "ready" {
		t.Fatal("revoking the Runner's current project grant changed the durable restore receipt")
	}
	t.Logf("native run %s peer=%t restored archive sha256=%s size=%d, original file sha256=%x, observer retained approval and released admission", run.ID, peer, final.Archive.SHA256, final.Archive.Size, expected)
}

func assertScyllaWorkspaceCaptureBusy(t *testing.T, ctx context.Context, origin, path string, owner *http.Cookie) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Origin", origin)
	request.AddCookie(owner)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if retryAfter := response.Header.Get("Retry-After"); response.StatusCode != http.StatusConflict || retryAfter != "1" {
		t.Fatalf("concurrent capture returned HTTP %d with Retry-After %q", response.StatusCode, retryAfter)
	}
	var failure struct{ Code string }
	if err := json.NewDecoder(response.Body).Decode(&failure); err != nil || failure.Code != domain.WorkspaceErrorBusy {
		t.Fatalf("concurrent capture returned code %q, want %q: %v", failure.Code, domain.WorkspaceErrorBusy, err)
	}
}

func assertScyllaWorkspacePeerResponse(t *testing.T, ctx context.Context, origin, token string, payload any, want int) {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+"/internal/native-runner-workspace", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(engine.ControlTokenHeader, token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != want {
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		t.Fatalf("native checkpoint peer probe returned HTTP %d, want %d: %s", response.StatusCode, want, detail)
	}
}
