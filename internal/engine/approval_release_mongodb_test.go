// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
)

type approvalReleaseLifecycle struct {
	*executionmongo.FixedTargetLifecycle
	beforeDecision func(domain.Run) error
}

func (r *approvalReleaseLifecycle) PutRunAtRevision(run domain.Run, revision int) error {
	if r.beforeDecision != nil {
		before := r.beforeDecision
		r.beforeDecision = nil
		if err := before(run); err != nil {
			return err
		}
	}
	return r.FixedTargetLifecycle.PutRunAtRevision(run, revision)
}

func TestMongoEngineApprovalCommitsAcrossWaitingWorkerRelease(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	stores, _, err := executionmongo.OpenExecutionStores(ctx, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	const (
		projectID  = "approval-race-project"
		workflowID = "approval-race-workflow"
		sandboxID  = "approval-race-sandbox"
		runnerID   = "approval-race-runner"
		workerID   = "approval-race-worker"
		gateID     = "gate"
		note       = "approved after the waiting worker released its lease"
	)
	owner, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: "approval-race-actor"})
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.Projects.PutProject(domain.Project{ID: projectID, Name: "Approval race project", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	if err := stores.Assets.PutSandbox(domain.SandboxProfile{ID: sandboxID, Name: "Approval race native", ProjectID: projectID, Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.RegisterRunner(domain.Runner{ID: runnerID, OwnerUserID: owner.ID, Name: "Approval race", OS: "linux",
		Status: domain.RunnerStatusOnline, RunnerVersion: "99.0.0", SessionTokenHash: strings.Repeat("a", 64)}, false); err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.SetRunnerSharedProjects(runnerID, owner.ID, []string{projectID}); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Workflows.SaveWorkflow(domain.WorkflowDefinition{ID: workflowID, Name: "Approval gate", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{{ID: gateID, Name: "Approve", Type: "approval"}}}); err != nil {
		t.Fatal(err)
	}
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	withRelease := &approvalReleaseLifecycle{FixedTargetLifecycle: lifecycle}
	api, err := NewFixedRunnerRuntime(runtime.NewManager(t.TempDir()), stores.Workflows, stores.Assets,
		ExecutionConfiguration{Projects: stores.Projects, Accounts: stores.Accounts, ProjectCredentials: stores.ProjectCredentials, Runners: stores.Runners},
		ExecutionRuntimeStores{Lifecycle: withRelease, Instances: stores.Instances, Workspaces: stores.Runs, Artifacts: stores.Runs, Timeline: stores.Runs})
	if err != nil {
		t.Fatal(err)
	}
	api.ConfigureExecution("approval-race-api", "approval-race-api", time.Minute, false)
	run, err := api.StartDispatchedRun(ctx, workflowID, "fixture", nil, domain.TelemetryContext{ProjectID: projectID,
		ResponsibleUserID: owner.ID, ExecutionRunnerID: runnerID, ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true,
	}, runstore.Dispatch{ProjectID: projectID, DispatchKey: "waiting-worker-release", Fingerprint: strings.Repeat("b", 64)})
	if err != nil {
		t.Fatal(err)
	}
	if err := lifecycle.TryAcquireRunLease(run.ID, workerID, run.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	waiting, ok := lifecycle.RunState(run.ID)
	if !ok || waiting.OwnerInstanceID != workerID || waiting.Generation <= 0 {
		t.Fatal("the original Worker did not acquire the run")
	}
	waiting.Status = "waiting"
	waiting.Nodes[gateID].Status, waiting.Nodes[gateID].Attempt = "waiting_approval", 1
	if err := lifecycle.PutRun(waiting); err != nil {
		t.Fatal(err)
	}
	parked, ok := lifecycle.RunState(run.ID)
	if !ok || parked.Status != "waiting" || parked.OwnerInstanceID != workerID {
		t.Fatal("the gate was not visible while the Worker still held its lease")
	}
	withRelease.beforeDecision = func(candidate domain.Run) error {
		if candidate.OwnerInstanceID != workerID || candidate.Generation != parked.Generation || candidate.Revision != parked.Revision {
			return fmt.Errorf("expected approval to observe the original lease and graph revision")
		}
		return lifecycle.ReleaseRunLease(run.ID, workerID, parked.Generation)
	}
	expected := NodeExpectation{NodeID: gateID, Status: "waiting_approval", Attempt: 1}
	if err := api.ApproveAs(run.ID, gateID, note, owner.ID, owner.LoginName, expected); err != nil {
		t.Fatal(err)
	}
	if err := api.ApproveAs(run.ID, gateID, "stale resubmission", owner.ID, owner.LoginName, expected); err == nil {
		t.Fatal("the stale gate decision was accepted again")
	}
	finished, ok := lifecycle.RunState(run.ID)
	if !ok || finished.Status != "running" || finished.Revision != parked.Revision+1 || finished.Generation != parked.Generation || finished.OwnerInstanceID != "" {
		t.Fatal("approval did not preserve the released lease and make one committed graph change")
	}
	gate := finished.Nodes[gateID]
	if gate == nil || gate.Status != "succeeded" || gate.Approval == nil || gate.Approval.UserID != owner.ID || gate.Approval.Attempt != 1 {
		t.Fatal("the waiting node did not retain the original approver and attempt")
	}
	events := 0
	for _, event := range finished.Events {
		if event.Type == "gate.approved" && event.NodeID == gateID {
			events++
		}
	}
	artifacts := map[string]int{}
	for _, artifact := range finished.Artifacts {
		if !strings.Contains(artifact.Content, note) {
			t.Fatalf("artifact %q does not contain the committed approval", artifact.Name)
		}
		artifacts[artifact.Name]++
	}
	if events != 1 || len(artifacts) != 2 || artifacts["decision"] != 1 || artifacts["human-context"] != 1 {
		t.Fatalf("approval event or artifacts were replayed: events=%d artifacts=%v", events, artifacts)
	}
}
