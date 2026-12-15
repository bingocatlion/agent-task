//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func boundWorkspaceFixture(t *testing.T) (root, target, identity string) {
	t.Helper()
	root = filepath.Join(t.TempDir(), "first-workspace-root")
	target = filepath.Join(root, "runs", "run-one")
	identity, err := bindRunnerWorkspace(root, "run-one")
	if err != nil || !domain.ValidRunnerWorkspaceIdentity(identity) {
		t.Fatalf("could not bind original workspace: %v", err)
	}
	return root, target, identity
}

func TestRecoverableBoundCleanupReplaysOnlyDurableOriginalWitness(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	task := domain.RunnerTask{
		ID: "rt-scc-" + strings.Repeat("f", 64), RunnerID: "registered-original", RunID: "run-one",
		Workspace: "runs/run-one", ExpectedWorkspaceIdentity: identity, WorkspaceCleanupGeneration: 3, Attempt: 1,
	}
	closes := 0
	cleanup := func() (string, error) {
		return recoverBoundRunnerWorkspace(context.Background(), root, task, func() { closes++ })
	}
	copyOfTask := task
	copyOfTask.ID = "rt-scc-" + strings.Repeat("e", 64)
	if err := os.Rename(target, target+"-elsewhere"); err != nil {
		t.Fatal(err)
	}
	if proof, err := cleanup(); !errors.Is(err, errBoundWorkspaceIdentity) || proof != "" {
		t.Fatalf("missing original created a witness: %q, %v", proof, err)
	}
	if err := os.Rename(target+"-elsewhere", target); err != nil {
		t.Fatal(err)
	}
	proof, err := cleanup()
	if err != nil || !domain.ValidRunnerWorkspaceIdentity(proof) || closes != 1 {
		t.Fatalf("original cleaning did not create a durable witness: %q, %v", proof, err)
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the original tree remains: %v", err)
	}
	task.Attempt++
	if replay, err := cleanup(); err != nil || replay != proof || closes != 1 {
		t.Fatalf("a later attempt did not reuse the exact witness: %q, %v", replay, err)
	}
	if _, err := recoverBoundRunnerWorkspace(context.Background(), root, copyOfTask, func() {}); !errors.Is(err, errBoundWorkspaceIdentity) {
		t.Fatalf("a different operation borrowed proof of removal: %v", err)
	}
	for _, change := range []func(*domain.RunnerTask){
		func(task *domain.RunnerTask) { task.RunnerID = "replacement-runner" },
		func(task *domain.RunnerTask) { task.WorkspaceCleanupGeneration++ },
		func(task *domain.RunnerTask) { task.ExpectedWorkspaceIdentity = strings.Repeat("0", 64) },
		func(task *domain.RunnerTask) { task.Workspace = "runs/run-two" },
	} {
		changed := task
		change(&changed)
		if _, err := recoverBoundRunnerWorkspace(context.Background(), root, changed, func() {}); !errors.Is(err, errBoundWorkspaceIdentity) {
			t.Fatalf("a different cleanup scope reused the witness: %v", err)
		}
	}
	replacement, err := bindRunnerWorkspace(root, task.RunID)
	if err != nil || replacement == identity {
		t.Fatalf("could not prepare a physically distinct replacement: %v", err)
	}
	if _, err := cleanup(); !errors.Is(err, errBoundWorkspaceIdentity) {
		t.Fatalf("replayed cleanup acknowledged a live replacement: %v", err)
	}
	if err := verifyRunnerWorkspace(root, task.RunID, replacement); err != nil {
		t.Fatalf("replayed cleanup touched the replacement: %v", err)
	}
}

func TestBoundRunnerWorkspaceCleanupUsesOriginalIdentity(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	if again, err := bindRunnerWorkspace(root, "run-one"); err != nil || again != identity {
		t.Fatalf("a reopened run did not retain its workspace identity: %v", err)
	}
	sibling := filepath.Join(root, "runs", "run-two")
	if err := os.Mkdir(sibling, 0o700); err != nil {
		t.Fatal(err)
	}
	readOnly := filepath.Join(target, boundWorkspaceChild, "module-cache")
	if err := os.Mkdir(readOnly, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(readOnly, "artifact"), []byte("retained metadata only"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(readOnly, 0o555); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer server.Close()
	d := &Daemon{cfg: Config{DefaultWorkspaceRoot: root}, client: NewClient(server.URL)}
	task := domain.RunnerTask{ID: "bound-cleanup", RunID: "run-one", Workspace: "runs/run-one", Provider: "terminal",
		Action: domain.RunnerTaskActionCleanupRun, ExpectedWorkspaceIdentity: identity}
	result := d.executeRunCleanup(context.Background(), task)
	if result.status != domain.RunnerTaskSuccess || result.workspaceIdentity != identity || result.exitCode != 0 {
		t.Fatalf("original workspace cleanup failed: %s", result.errMsg)
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("original workspace still exists: %v", err)
	}
	if _, err := os.Lstat(sibling); err != nil {
		t.Fatalf("neighboring run was affected by cleanup: %v", err)
	}
	if missing := d.executeRunCleanup(context.Background(), task); missing.status != domain.RunnerTaskFailed || missing.workspaceIdentity != "" {
		t.Fatalf("missing bound workspace was reported as a fresh success: %s", missing.errMsg)
	}
	task.ExpectedWorkspaceIdentity = ""
	if legacy := d.executeRunCleanup(context.Background(), task); legacy.status != domain.RunnerTaskSuccess || legacy.workspaceIdentity != "" {
		t.Fatalf("legacy absent workspace behavior changed: %s", legacy.errMsg)
	}
}

func TestBoundRunnerWorkspaceRejectsMovedSymlinkAndReplacedChild(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	if err := removeBoundRunnerWorkspace(root, "run-one", strings.Repeat("A", 64), func() {}); !errors.Is(err, errBoundWorkspaceIdentity) {
		t.Fatalf("noncanonical identity reached cleanup: %v", err)
	}
	if err := removeBoundRunnerWorkspace(filepath.Dir(root), "run-one", identity, func() {}); !errors.Is(err, errBoundWorkspaceIdentity) {
		t.Fatalf("wrong Runner root reached cleanup: %v", err)
	}
	moved := target + "-moved"
	if err := os.Rename(target, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(moved, target); err != nil {
		t.Fatal(err)
	}
	if err := removeBoundRunnerWorkspace(root, "run-one", identity, func() {}); !errors.Is(err, errBoundWorkspaceIdentity) {
		t.Fatalf("symbolic link to a moved run reached cleanup: %v", err)
	}
	if _, err := os.Stat(filepath.Join(moved, domain.RunnerWorkspaceIdentityMarker)); err != nil {
		t.Fatalf("failed cleanup touched the moved workspace: %v", err)
	}
	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(moved, target); err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(target, boundWorkspaceChild)
	if err := os.Rename(child, child+"-original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(child, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := removeBoundRunnerWorkspace(root, "run-one", identity, func() {}); !errors.Is(err, errBoundWorkspaceIdentity) {
		t.Fatalf("replacement child reached cleanup: %v", err)
	}
	if _, err := os.Stat(child); err != nil {
		t.Fatalf("replacement child was affected: %v", err)
	}
}

func TestBoundRunnerCheckpointExportRejectsReplacementWorkspace(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	workspace := filepath.Join(target, boundWorkspaceChild)
	if err := os.WriteFile(filepath.Join(workspace, "note"), []byte("bound original bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	d := &Daemon{cfg: Config{DefaultWorkspaceRoot: root}}
	defer d.checkpointTransfers.Close()
	request := domain.RunnerWorkspaceRequest{RunID: "run-one", RunStatus: "waiting", WorkspaceLayout: domain.RunnerWorkspaceLayoutShared,
		Operation: domain.RunnerWorkspaceOperationCheckpointExport, BoundCheckpointIdentity: identity,
		NativeCheckpointScope: strings.Repeat("a", 64)}
	response := d.readRunnerWorkspace(t.Context(), request)
	var export domain.WorkspaceCheckpointTransfer
	if response.Status != http.StatusOK || response.Error != "" || json.Unmarshal(response.Payload, &export) != nil ||
		export.ID == "" || export.WorkspaceIdentity != identity || export.NativeCheckpointScope != request.NativeCheckpointScope {
		t.Fatalf("original workspace was not exported with its bound identity: %+v", response)
	}
	readRequest := request
	readRequest.Operation = domain.RunnerWorkspaceOperationCheckpointRead
	readRequest.CheckpointTransfer = &domain.WorkspaceCheckpointTransfer{ID: export.ID}
	wrongScope := readRequest
	wrongScope.NativeCheckpointScope = strings.Repeat("b", 64)
	if response = d.readRunnerWorkspace(t.Context(), wrongScope); response.Status != http.StatusConflict {
		t.Fatalf("successor lease could read the original transfer handle: %+v", response)
	}
	wrongScope.Operation = domain.RunnerWorkspaceOperationCheckpointClose
	if response = d.readRunnerWorkspace(t.Context(), wrongScope); response.Status != http.StatusConflict {
		t.Fatalf("successor lease could close the original transfer handle: %+v", response)
	}
	var chunk domain.WorkspaceCheckpointTransfer
	response = d.readRunnerWorkspace(t.Context(), readRequest)
	if response.Status != http.StatusOK || json.Unmarshal(response.Payload, &chunk) != nil ||
		chunk.NativeCheckpointScope != request.NativeCheckpointScope || len(chunk.Data) == 0 {
		t.Fatalf("original checkpoint handle did not remain readable: %+v", response)
	}
	closeRequest := request
	closeRequest.Operation, closeRequest.CheckpointTransfer = domain.RunnerWorkspaceOperationCheckpointClose, &export
	if response = d.readRunnerWorkspace(t.Context(), closeRequest); response.Error != "" {
		t.Fatalf("could not close the original export: %+v", response)
	}
	retired := workspace + "-original"
	if err := os.Rename(workspace, retired); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(workspace, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "note"), []byte("replacement bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	response = d.readRunnerWorkspace(t.Context(), request)
	if response.Status != http.StatusConflict || response.Error != errBoundWorkspaceIdentity.Error() || len(response.Payload) != 0 || d.checkpointTransfers.Active() {
		t.Fatalf("replacement checkout escaped its physical identity gate: %+v", response)
	}
	if data, err := os.ReadFile(filepath.Join(retired, "note")); err != nil || string(data) != "bound original bytes" {
		t.Fatalf("refused export touched original bytes: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "note")); err != nil || string(data) != "replacement bytes" {
		t.Fatalf("refused export touched replacement bytes: %v", err)
	}
}

func TestBoundRunnerWorkspaceRestoresReplacementRacingDetach(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	original := target + "-original"
	const preserved = "replacement-data"
	err := removeBoundRunnerWorkspace(root, "run-one", identity, func() {
		if err := os.Rename(target, original); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(target, boundWorkspaceChild), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(target, boundWorkspaceChild, "keep"), []byte(preserved), 0o600); err != nil {
			t.Fatal(err)
		}
		marker, err := os.ReadFile(filepath.Join(original, domain.RunnerWorkspaceIdentityMarker))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(target, domain.RunnerWorkspaceIdentityMarker), marker, 0o600); err != nil {
			t.Fatal(err)
		}
	})
	if !errors.Is(err, errBoundWorkspaceIdentity) {
		t.Fatalf("replacement root was not rejected: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(target, boundWorkspaceChild, "keep")); err != nil || string(got) != preserved {
		t.Fatalf("replacement data was not restored without deletion: %v", err)
	}
	if _, err := os.Stat(filepath.Join(original, domain.RunnerWorkspaceIdentityMarker)); err != nil {
		t.Fatalf("racing cleanup touched original data outside canonical path: %v", err)
	}
}
