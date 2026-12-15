// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
	"agentflow/internal/workflowstore"
)

func TestMongoFixedRunnerNestedWorkflowSurvivesWorkerRestart(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	stores, _, err := executionmongo.OpenExecutionStores(ctx, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: "sop-engine-owner"})
	if err != nil {
		t.Fatal(err)
	}
	const (
		projectID  = "engine-sop-project"
		otherID    = "engine-sop-shared-source"
		sandboxID  = "engine-sop-native"
		runnerID   = "engine-sop-runner"
		leafID     = "engine-sop-generic"
		sharedID   = "engine-sop-shared-child"
		privateID  = "engine-sop-private-child"
		rootID     = "engine-sop-root"
		blockedID  = "engine-sop-foreign-reference"
		callNodeID = "delegate"
		gateID     = "review"
	)
	for _, project := range []string{projectID, otherID} {
		if err := stores.Projects.PutProject(domain.Project{ID: project, Name: project, OwnerID: owner.ID}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stores.Assets.PutSandbox(domain.SandboxProfile{ID: sandboxID, Name: "Frozen Native", ProjectID: projectID, Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.RegisterRunner(domain.Runner{ID: runnerID, OwnerUserID: owner.ID, Name: "Nested Runner", OS: "linux",
		Status: domain.RunnerStatusOnline, RunnerVersion: "99.0.0", NativeSandboxAvailable: true, SessionTokenHash: strings.Repeat("b", 64),
	}, false); err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.SetOwnedRunnerRunLimit(ctx, runnerID, owner.ID, 1); err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.SetRunnerSharedProjects(runnerID, owner.ID, []string{projectID}); err != nil {
		t.Fatal(err)
	}
	leaf := domain.WorkflowDefinition{ID: leafID, Name: "Generic approval", SandboxProfileID: workflowstore.DefaultSandboxProfileID,
		Nodes: []domain.WorkflowNode{{ID: gateID, Name: "Review", Type: "approval"}}}
	if err := stores.Workflows.PutGenericTemplate(workflowstore.GenericTemplate{Workflow: leaf}); err != nil {
		t.Fatal(err)
	}
	saveCaller := func(id, project, target, sandbox string, shared bool) {
		t.Helper()
		_, err := stores.Workflows.SaveWorkflow(domain.WorkflowDefinition{ID: id, Name: id, ProjectID: project, Shared: shared, SandboxProfileID: sandbox,
			Nodes: []domain.WorkflowNode{{ID: callNodeID, Name: "Delegate", Type: "sop", SOPWorkflowID: target, MaxAttempts: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	saveCaller(sharedID, otherID, leafID, workflowstore.DefaultSandboxProfileID, true)
	saveCaller(privateID, otherID, leafID, workflowstore.DefaultSandboxProfileID, false)
	saveCaller(rootID, projectID, sharedID, sandboxID, false)
	saveCaller(blockedID, projectID, privateID, sandboxID, false)

	lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	config := ExecutionConfiguration{Projects: stores.Projects, Accounts: stores.Accounts, ProjectCredentials: stores.ProjectCredentials, Runners: stores.Runners}
	deps := ExecutionRuntimeStores{Lifecycle: lifecycle, Instances: stores.Instances, Workspaces: stores.Runs, Artifacts: stores.Runs, Timeline: stores.Runs}
	newEngine := func(id string, executes bool) *Engine {
		t.Helper()
		worker, err := NewFixedRunnerRuntime(runtime.NewManager(t.TempDir()), stores.Workflows, stores.Assets, config, deps)
		if err != nil {
			t.Fatal(err)
		}
		worker.ConfigureExecution(id, id, 20*time.Second, executes)
		if !worker.NestedRunnerWorkflowsAvailable() {
			t.Fatal("fixed execution lifecycle did not enable atomic nested LOOPs")
		}
		return worker
	}
	startWorker := func(id string) func() {
		worker := newEngine(id, true)
		claimCtx, stop := context.WithCancel(ctx)
		worker.StartClaimLoop(claimCtx)
		drain := func() {
			stop()
			drainCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := worker.Drain(drainCtx); err != nil {
				t.Errorf("drain worker: %v", err)
			}
		}
		t.Cleanup(drain)
		return drain
	}
	api := newEngine("sop-engine-api", false)
	auto := domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: owner.ID, ExecutionPool: domain.ExecutionPoolProjectAuto}
	start := func(flow, key string) (domain.Run, error) {
		return api.StartDispatchedRun(ctx, flow, "fixture", nil, auto,
			runstore.Dispatch{ProjectID: projectID, DispatchKey: key, Fingerprint: strings.Repeat("d", 64)})
	}
	if _, err := start(blockedID, "foreign-child"); err == nil {
		t.Fatal("a private workflow from another project was admitted as a child")
	}
	if _, err := stores.Runs.RunForDispatch(projectID, "foreign-child", ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("denied nested workflow left a launch receipt: %v", err)
	}
	parent, err := start(rootID, "nested-root")
	if err != nil {
		t.Fatal(err)
	}
	firstWorker := startWorker("sop-engine-first")
	await := func(description string, predicate func() bool) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 9*time.Second)
		defer cancel()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for !predicate() {
			select {
			case <-deadline.Done():
				current, _ := stores.Runs.RunState(parent.ID)
				t.Fatalf("%s: parent status=%q node=%+v", description, current.Status, current.Nodes[callNodeID])
			case <-ticker.C:
			}
		}
	}
	var child, grandchild domain.Run
	await("the generic child approval must be reachable at quota one", func() bool {
		parent, _ = stores.Runs.RunState(parent.ID)
		if nr := parent.Nodes[callNodeID]; nr == nil || nr.ChildRunID == "" {
			return false
		}
		child, _ = stores.Runs.RunState(parent.Nodes[callNodeID].ChildRunID)
		if nr := child.Nodes[callNodeID]; nr == nil || nr.ChildRunID == "" {
			return false
		}
		grandchild, _ = stores.Runs.RunState(child.Nodes[callNodeID].ChildRunID)
		return grandchild.Status == "waiting" && grandchild.Nodes[gateID] != nil && grandchild.Nodes[gateID].Status == "waiting_approval"
	})
	if parent.AdmissionState != "held" || parent.ExecutionContext.ExecutionRunnerID != runnerID ||
		child.AdmissionState != "" || grandchild.AdmissionState != "" || !fixedChildMatches(parent, child, callNodeID) ||
		!fixedChildMatches(child, grandchild, callNodeID) || grandchild.ExecutionContext.WorkspaceRunID != parent.ID {
		t.Fatal("nested LOOP did not borrow the original Runner, project, sandbox and single slot")
	}
	if err := stores.Workflows.DeleteWorkflow(sharedID); err != nil {
		t.Fatal(err)
	}
	firstWorker()
	_ = startWorker("sop-engine-restored")
	note := "approved in original generic child after worker restart"
	if err := api.ApproveAs(grandchild.ID, gateID, note, owner.ID, owner.LoginName); err != nil {
		t.Fatal(err)
	}
	await("parent should import the original child result", func() bool {
		parent, _ = stores.Runs.RunProgress(parent.ID)
		return parent.Status == "succeeded"
	})
	linked, err := lifecycle.DispatchChildRunIDs(parent.ID)
	if err != nil || !slices.Equal(linked, []string{child.ID}) || parent.Nodes[callNodeID].ChildRunID != child.ID {
		t.Fatalf("worker restart created a duplicate child: %v %v", linked, err)
	}
	decision := slices.IndexFunc(parent.Artifacts, func(artifact domain.Artifact) bool { return artifact.Name == "decision" })
	if decision < 0 || parent.Artifacts[decision].NodeID != callNodeID || parent.Artifacts[decision].BlobID == "" {
		t.Fatalf("nested approval did not publish a parent-scoped blob: %+v", parent.Artifacts)
	}
	_, body, err := stores.Runs.OpenArtifactContent(ctx, parent.ID, parent.Artifacts[decision].ID)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil || !strings.Contains(string(data), note) {
		t.Fatalf("parent did not receive the approved child result: %v", err)
	}
}
