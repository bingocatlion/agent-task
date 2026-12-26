// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestMRGateFencesDeliveryOnTheOriginalRun(t *testing.T) {
	// The native Linux sandbox has a private /tmp. Its test Git origin must
	// stay outside that mount so the gate can inspect the pushed commits.
	root, err := os.MkdirTemp("/var/tmp", "mantis-mr-gate-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Error(err)
		}
	})
	const branch = "feature/review-original-run"
	const actorID = 401
	const projectID = "mr-gate-project"
	const repositoryID = "github:fixture/original-run"
	const reviewNode = "review"
	source, remote := filepath.Join(root, "source"), filepath.Join(root, "remote.git")
	writeGitRepoWithWorkBranch(t, source, remote, branch)
	gitRevision := func(ref string) string {
		t.Helper()
		output, err := exec.Command("git", "-C", source, "rev-parse", ref).Output()
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(output))
	}
	tip, stale := gitRevision(branch), gitRevision("master")
	for _, scenario := range []struct {
		name, head, status, detail string
		providerErr                error
		lookups                    int32
	}{
		{name: "exact tip", head: tip, status: "succeeded", lookups: 1},
		{name: "stale tip", head: stale, status: "failed", detail: "还没有包含远端工作分支的 " + tip, lookups: 3},
		{name: "provider unavailable", status: "waiting", detail: "fixture MR lookup unavailable", providerErr: errors.New("fixture MR lookup unavailable"), lookups: 1},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store, err := repo.OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(store.Close)
			if err := store.PutUser(domain.User{ID: actorID, LoginName: "mr-reviewer"}); err != nil {
				t.Fatal(err)
			}
			if err := store.PutProject(domain.Project{ID: projectID, Name: "MR review", OwnerID: actorID}); err != nil {
				t.Fatal(err)
			}
			agent := domain.AgentDefinition{
				ID: "mr-review", Name: "MR review", ExecutorID: "mock",
				Verification: []domain.VerificationGate{{ID: "mr", Name: "Verify MR", Mode: domain.VerificationModeMR, Required: true, OnFailure: "loop"}},
				Loop:         domain.AgentLoopPolicy{Enabled: true, MaxIterations: 3, ExitCondition: "all_gates_pass", OnExhausted: "fail"},
			}
			if err := store.PutAgent(agent); err != nil {
				t.Fatal(err)
			}
			workflow := domain.WorkflowDefinition{ID: "mr-review-loop", Name: "MR review", ProjectID: projectID, SandboxProfileID: repo.TestNativeSandboxID,
				Nodes: []domain.WorkflowNode{{ID: reviewNode, Name: "Review", Type: "agent", AgentID: agent.ID, ExecutorID: "mock", MaxAttempts: 1}}}
			if err := store.PutWorkflow(workflow); err != nil {
				t.Fatal(err)
			}
			engine := New(store, runtime.NewManager(t.TempDir()))
			var lookups atomic.Int32
			engine.FindBranchMRsInto = func(query domain.BranchMRQuery) ([]domain.DeliveryMR, error) {
				lookups.Add(1)
				if query.ProjectID != projectID || query.RemoteProject != repositoryID || query.SourceBranch != branch ||
					query.TargetBranch != "master" || query.ResponsibleUserID != actorID {
					t.Error("MR lookup lost the frozen project, branches or responsible user")
					return nil, errors.New("unexpected MR lookup scope")
				}
				if scenario.providerErr != nil {
					return nil, scenario.providerErr
				}
				return []domain.DeliveryMR{{URL: "https://github.com/fixture/original-run/pull/1", State: "opened", TargetBranch: "master", HeadSHA: scenario.head}}, nil
			}
			started, err := engine.StartWithExecutionContext(workflow.ID, "Review delivery", domain.RepositoryContext{
				RepositoryID: "git-fixture", Name: "Git fixture", CloneURL: remote, GongfengProjectID: repositoryID,
				BaseBranch: "master", WorkBranch: branch, RequireExistingWorkBranch: true,
			}, domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: actorID})
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, store, started.ID, scenario.status)
			current, found := store.Run(started.ID)
			node := current.Nodes[reviewNode]
			if !found || node == nil || lookups.Load() != scenario.lookups || !strings.Contains(node.Error, scenario.detail) {
				t.Fatalf("MR gate run=%v lookups=%d node=%+v", found, lookups.Load(), node)
			}
			if scenario.status != "waiting" {
				return
			}
			waitRun(t, store, started.ID, 10*time.Second, func(r domain.Run) bool {
				return r.OwnerInstanceID == "" && !engine.isRunSchedulerActive(r.ID)
			})
			if err := engine.ApproveAs(started.ID, reviewNode, "Checked the MR manually", actorID, "mr-reviewer",
				NodeExpectation{NodeID: reviewNode, Status: "waiting_approval", Attempt: 1}); err != nil {
				t.Fatal(err)
			}
			waitFor(t, store, started.ID, "succeeded")
			saved, _ := store.Run(started.ID)
			node = saved.Nodes[reviewNode]
			if node == nil || node.Approval == nil || node.Approval.UserID != actorID || node.Approval.Attempt != 1 || lookups.Load() != 1 {
				t.Fatalf("manual approval changed the original attempt: node=%+v lookups=%d", node, lookups.Load())
			}
		})
	}
}
