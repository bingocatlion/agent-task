//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestRecoverableBoundCleanupHandlesBothDetachmentBoundaries(t *testing.T) {
	for _, phase := range []string{"rename_before_witness", "partial_removal_after_witness"} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			root, _, identity := boundWorkspaceFixture(t)
			task := domain.RunnerTask{ID: "rt-scc-" + strings.Repeat("d", 64), RunID: "run-one", RunnerID: "fixture-runner",
				Workspace: "runs/run-one", ExpectedWorkspaceIdentity: identity, WorkspaceCleanupGeneration: 1, Attempt: 2}
			base, baseInfo, err := openBoundPath(nil, root)
			if err != nil {
				t.Fatal(err)
			}
			defer base.Close()
			runs, runsInfo, err := openBoundPath(base, "runs")
			if err != nil {
				t.Fatal(err)
			}
			defer runs.Close()
			witnesses, _, err := openPrivateCleanupDir(base, boundCleanupDirectory)
			if err != nil {
				t.Fatal(err)
			}
			defer witnesses.Close()
			stage, stageInfo, err := openPrivateCleanupDir(witnesses, task.ID)
			if err != nil {
				t.Fatal(err)
			}
			defer stage.Close()
			var expected string
			if phase == "rename_before_witness" {
				if err := detachCleanupWorkspace(runs, stage, task.RunID); err != nil {
					t.Fatal(err)
				}
			} else {
				witness := boundCleanupWitness{Version: 1, Scope: boundCleanupScope{Runner: task.RunnerID, Task: task.ID,
					Run: task.RunID, Workspace: task.Workspace, Identity: identity, Generation: task.WorkspaceCleanupGeneration},
					Base: boundWorkspaceFileKey(baseInfo), Runs: boundWorkspaceFileKey(runsInfo), Stage: boundWorkspaceFileKey(stageInfo)}
				raw, err := prepareBoundCleanupWitness(ctx, root, runs, stage, witness, func() {})
				if err != nil {
					t.Fatal(err)
				}
				digest := sha256.Sum256(raw)
				expected = hex.EncodeToString(digest[:])
				// Recursive deletion can remove the marker and workspace
				// child while leaving the detached original directory.
				if err := stage.Remove(filepath.Join(detachedRunName, domain.RunnerWorkspaceIdentityMarker)); err != nil {
					t.Fatal(err)
				}
				if err := stage.RemoveAll(filepath.Join(detachedRunName, boundWorkspaceChild)); err != nil {
					t.Fatal(err)
				}
			}
			proof, err := recoverBoundRunnerWorkspace(ctx, root, task, func() { t.Fatal("recovery closed a potentially replacement sandbox") })
			if err != nil || !domain.ValidRunnerWorkspaceIdentity(proof) || expected != "" && proof != expected {
				t.Fatalf("did not recover the exact original detachment: %q %v", proof, err)
			}
			if _, err := stage.Lstat(detachedRunName); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the original detached tree remained: %v", err)
			}
			if _, err := stage.Lstat(boundCleanupWitnessFile); err != nil {
				t.Fatalf("recovery removed its durable witness before settlement: %v", err)
			}
		})
	}
}
