//go:build linux || darwin

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestRunnerFallbackReportsChangesAfterVerifyingCheckout(t *testing.T) {
	const workBranch = "feature/runner-recovery"
	remote := bareRemoteWithBaseline(t)
	runGitT(t, "", "--git-dir", remote, "branch", workBranch, "master")
	const recoverCLI = `#!/bin/sh
set -eu
IFS= read -r branch < fixture-branch.txt
IFS= read -r origin < fixture-origin.txt
git clone --quiet --branch "$branch" -- recovery.bundle checkout
git -C checkout remote set-url origin "$origin"
printf '%s\n' 'package recovery' > checkout/draft.go
printf '%s\n' 'verified fixture result' > handoff.txt
`
	for _, tc := range []struct {
		name       string
		branch     string
		recover    bool
		misbound   bool
		diagnostic string
	}{
		{name: "verified_checkout", branch: workBranch, recover: true},
		{name: "wrong_branch", branch: "master", recover: true, diagnostic: "不是工作区记录的工作分支"},
		{name: "wrong_origin", branch: workBranch, recover: true, misbound: true, diagnostic: "origin differs from the frozen clone URL"},
		{name: "fallback_disabled", branch: workBranch, diagnostic: "repository checkout:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workspace := t.TempDir()
			wantOrigin := filepath.Join(t.TempDir(), "unavailable.git")
			observedOrigin := wantOrigin
			if tc.misbound {
				observedOrigin += ".other"
			}
			cli := filepath.Join(workspace, "recover.sh")
			if err := os.WriteFile(cli, []byte(recoverCLI), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(workspace, "fixture-branch.txt"), []byte(tc.branch+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(workspace, "fixture-origin.txt"), []byte(observedOrigin+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			runGitT(t, "", "--git-dir", remote, "bundle", "create", filepath.Join(workspace, "recovery.bundle"), "--all")
			const runID, taskID = "runner-recovery-run", "recover-repository"
			lease := time.Now().Add(time.Minute)
			task := domain.RunnerTask{ID: taskID, RunID: runID, NodeID: "recover", Provider: "custom",
				Status: domain.RunnerTaskLeased, Attempt: 1, LeaseUntil: &lease, Workspace: workspace,
				Sandbox: &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{ID: "native", Driver: domain.SandboxDriverNative}},
				Invocation: &domain.RunnerInvocation{
					RunID: runID, NodeID: "recover", InvocationID: taskID,
					Executor: domain.ExecutorDefinition{Kind: "custom", Binary: cli},
					Agent:    domain.AgentDefinition{ID: "fixture-agent", Name: "Fixture runner"},
					Repositories: []domain.RunnerRepository{{RepositoryID: "source", Name: "Source", CloneURL: wantOrigin,
						Ref: "master", WorkBranch: workBranch, Dir: "checkout", RequireExistingWorkBranch: true}},
					RepositoryPreparationFallback: tc.recover, DisableBrowser: true,
					ReportOutputs: true, OutputFiles: []string{"handoff.txt"},
					Artifacts: []domain.ArtifactContract{{Name: "handoff", Path: "handoff.txt", Required: true}},
				}}
			daemon, _, completed := managedTestDaemon(t, "", []domain.RunnerTask{task}, nil, nil)
			t.Cleanup(func() { daemon.closeRunSandboxes(context.Background(), runID) })
			claimed, found, err := daemon.claimTask(t.Context(), []string{"custom"}, 1)
			if err != nil || !found || claimed == nil || claimed.ID != taskID || claimed.RunID != runID || claimed.Attempt != 1 {
				t.Fatalf("original task was not claimed: found=%t, error=%v", found, err)
			}
			atomic.AddInt32(&daemon.running, 1)
			daemon.executeTask(t.Context(), *claimed)
			var report CompleteRequest
			select {
			case report = <-completed:
			case <-time.After(5 * time.Second):
				t.Fatal("Runner did not send the completion receipt")
			}
			if tc.diagnostic != "" {
				if report.Status != domain.RunnerTaskFailed || !strings.Contains(report.Error, tc.diagnostic) ||
					len(report.Artifacts) != 0 || report.Outputs != nil {
					t.Fatalf("unverified checkout uploaded outputs or lost its failure: %+v", report)
				}
				if !tc.recover {
					if _, err := os.Stat(filepath.Join(workspace, "handoff.txt")); !os.IsNotExist(err) {
						t.Fatalf("disallowed fallback executed the Agent: %v", err)
					}
				}
				return
			}
			const handoff = "verified fixture result\n"
			if report.Status != domain.RunnerTaskSuccess || report.Outputs == nil ||
				report.Outputs.Files["handoff.txt"] != handoff || report.Artifacts["handoff"] != handoff {
				t.Fatalf("valid checkout did not complete with its declared artifact: %+v", report)
			}
			if inventory := report.Outputs.Patches["checkout"]; !strings.Contains(inventory, "draft.go") {
				t.Fatalf("verified checkout omitted its patch inventory: %q", inventory)
			}
			if branch := runGitT(t, filepath.Join(workspace, "checkout"), "branch", "--show-current"); branch != workBranch {
				t.Fatalf("Runner retained branch %q instead of %q", branch, workBranch)
			}
		})
	}
}
