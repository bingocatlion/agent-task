// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
)

func TestMongoFixedRunnerRuntimeWithoutSQLScriptApprovalAndCleanup(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	accounts, err := executionmongo.OpenAccountsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	issues, err := executionmongo.OpenIssuesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	vault, err := executionmongo.OpenProjectCredentialsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	instances, err := executionmongo.OpenEngineInstancesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	assets, err := executionmongo.OpenAssetsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{Sandbox: assets.LookupWorkflowSandbox, AgentScopes: assets.ValidateWorkflowAgentScopes})
	if err != nil {
		t.Fatal(err)
	}
	const (
		projectID  = "no-sql-fixed-project"
		runnerID   = "no-sql-fixed-runner"
		sandboxID  = "no-sql-fixed-sandbox"
		workflowID = "no-sql-fixed-workflow"
		runIssueID = "no-sql-fixed-issue"
		marker     = "runner command completed"
	)
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "no-sql-runner-owner"})
	if err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: projectID, Name: "Mongo project", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	if err := issues.PutIssue(domain.Issue{ID: runIssueID, ProjectID: projectID, Title: "Mongo issue"}); err != nil {
		t.Fatal(err)
	}
	if err := runners.RegisterRunner(domain.Runner{ID: runnerID, Status: domain.RunnerStatusOnline,
		RunnerVersion: "99.0.0", SessionTokenHash: strings.Repeat("c", 64),
		Runtimes: []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline},
			{Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal}}}, false); err != nil {
		t.Fatal(err)
	}
	if err := assets.PutSandbox(domain.SandboxProfile{ID: sandboxID, Name: "Fixture native", ProjectID: projectID, Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatal(err)
	}
	node := domain.WorkflowNode{ID: "step", Name: "Step", Type: "command", MaxAttempts: 1, Command: "printf '%s' '" + marker + "'"}
	approval := domain.WorkflowNode{ID: "approve", Name: "Approve", Type: "approval"}
	wf, err := workflows.SaveWorkflow(domain.WorkflowDefinition{ID: workflowID, Name: "Fixed terminal", ProjectID: projectID,
		SandboxProfileID: sandboxID, Nodes: []domain.WorkflowNode{node, approval},
		Edges: []domain.WorkflowEdge{{Source: node.ID, Target: approval.ID, When: "success"}}})
	if err != nil {
		t.Fatal(err)
	}
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(runs, executionmongo.FixedTargetSettings{PlatformRunnerIDs: []string{runnerID}})
	if err != nil {
		t.Fatal(err)
	}
	config := ExecutionConfiguration{Projects: projects, Accounts: accounts, ProjectCredentials: vault, Runners: runners, Issues: issues}
	stores := ExecutionRuntimeStores{Lifecycle: lifecycle, Instances: instances, Workspaces: runs, Timeline: runs, Artifacts: runs}
	worker, err := NewFixedRunnerRuntime(runtime.NewManager(t.TempDir()), workflows, assets, config, stores)
	if err != nil {
		t.Fatal(err)
	}
	worker.ConfigureExecution("no-sql-worker", "no-sql-host", 20*time.Second, true)
	workerCtx, stopWorker := context.WithCancel(ctx)
	worker.StartClaimLoop(workerCtx)
	worker.StartMaintenance(workerCtx)
	t.Cleanup(func() {
		stopWorker()
		d, c := context.WithTimeout(context.Background(), 3*time.Second)
		defer c()
		_ = worker.Drain(d)
	})
	ec := domain.TelemetryContext{ProjectID: projectID, IssueID: runIssueID, ResponsibleUserID: owner.ID, ExecutionPinned: true,
		ExecutionRunnerID: runnerID, ExecutionMode: domain.ExecutionModeRunner}
	scheduled := ec
	scheduled.ScheduleJobID = "unsupported"
	if err := worker.validateFixedRunnerWorkflow(wf, nil, scheduled); !errors.Is(err, ErrFixedRunnerFeatureUnavailable) {
		t.Fatalf("legacy schedule reached fixed runtime: %v", err)
	}
	dispatch := runstore.Dispatch{ProjectID: projectID, DispatchKey: "script-approval", Fingerprint: strings.Repeat("b", 64)}
	run, err := worker.StartDispatchedRun(ctx, workflowID, "fixture", nil, ec, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	wait := func(description string, poll func() bool) {
		t.Helper()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		limit := time.NewTimer(10 * time.Second)
		defer limit.Stop()
		for {
			if poll() {
				return
			}
			select {
			case <-limit.C:
				current, _ := runs.RunState(run.ID)
				t.Fatalf("%s: status=%q graph=%+v", description, current.Status, current.Nodes)
			case <-ticker.C:
			}
		}
	}
	claim := func(provider, action string) domain.RunnerTask {
		t.Helper()
		var result domain.RunnerTask
		wait("Runner task did not reach the Mongo queue", func() bool {
			next, found, err := runners.ClaimRunnerTask(runnerID, []string{provider}, time.Now(), time.Minute, true)
			if err != nil {
				t.Fatal(err)
			}
			if found && (next.RunID != run.ID || next.Action != action) {
				t.Fatalf("unexpected Runner target/action: id=%q action=%q", next.RunID, next.Action)
			}
			result = next
			return found
		})
		return result
	}
	command := claim("terminal", "")
	if !strings.Contains(command.Command, marker) || command.Invocation == nil || command.Invocation.RunID != run.ID || command.Sandbox == nil {
		t.Fatal("command was not materialized for the external Runner")
	}
	if err := runners.StartRunnerTask(command.ID, runnerID, command.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	zero := 0
	if err := runners.CompleteRunnerTask(command.ID, runnerID, command.Attempt, domain.RunnerTaskSuccess,
		&zero, marker, "", nil, &domain.RunnerTaskOutputs{}, time.Now()); err != nil {
		t.Fatal(err)
	}
	worker.NotifyRunnerTaskChanged(command.ID)
	wait("worker did not reach approval", func() bool {
		current, ok := runs.RunState(run.ID)
		return ok && current.Status == "waiting" && current.OwnerInstanceID == "" && current.Nodes[node.ID].Status == "succeeded" &&
			current.Nodes[approval.ID].Status == "waiting_approval"
	})
	if err := worker.ApproveAs(run.ID, approval.ID, "approved in Mongo", owner.ID, owner.LoginName); err != nil {
		t.Fatal(err)
	}
	wait("worker did not settle approved workflow", func() bool {
		current, ok := runs.RunState(run.ID)
		return ok && current.Status == "succeeded" && current.WorkspaceCleanedAt.After(time.Time{})
	})
	cleanup := claim("terminal", domain.RunnerTaskActionCleanupRun)
	if err := runners.CompleteRunnerTask(cleanup.ID, runnerID, cleanup.Attempt, domain.RunnerTaskSuccess,
		&zero, "", "", nil, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	worker.OnRunnerTaskCompleted(domain.RunnerTask{ID: cleanup.ID, RunID: run.ID, Action: cleanup.Action, Status: domain.RunnerTaskSuccess})
	settled, err := worker.DispatchRunSettled(run)
	if err != nil || settled {
		t.Fatalf("stale initial graph unexpectedly settled: %t %v", settled, err)
	}
	persisted, _ := runs.RunState(run.ID)
	settled, err = worker.DispatchRunSettled(persisted)
	if err != nil || !settled || persisted.Nodes[approval.ID].Approval == nil || len(persisted.Artifacts) == 0 {
		t.Fatalf("verified engine decision and cleanup receipt missing: settled=%t error=%v", settled, err)
	}
	dispatch.DispatchKey = "script-pause-cancel"
	run, err = worker.StartDispatchedRun(ctx, workflowID, "pause fixture", nil, ec, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	command = claim("terminal", "")
	if err := runners.StartRunnerTask(command.ID, runnerID, command.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := worker.Pause(run.ID); err != nil {
		t.Fatal(err)
	}
	wait("pause did not reach the remote task", func() bool {
		control, ok := runners.RunnerTaskControl(command.ID)
		return ok && control.DesiredState == domain.RunnerTaskDesiredCancel
	})
	if err := runners.CompleteRunnerTask(command.ID, runnerID, command.Attempt, domain.RunnerTaskCanceled,
		nil, "", "fixture Runner stopped", nil, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	wait("paused run did not release the scheduler lease", func() bool {
		current, ok := runs.RunState(run.ID)
		return ok && current.Status == "waiting" && current.PauseRequested && current.OwnerInstanceID == ""
	})
	if err := worker.Cancel(run.ID); err != nil {
		t.Fatal(err)
	}
	wait("cancel did not settle a paused fixed run", func() bool {
		current, ok := runs.RunState(run.ID)
		return ok && current.Status == "cancelled" && !current.WorkspaceCleanedAt.IsZero()
	})
	cleanup = claim("terminal", domain.RunnerTaskActionCleanupRun)
	if err := runners.CompleteRunnerTask(cleanup.ID, runnerID, cleanup.Attempt, domain.RunnerTaskSuccess,
		&zero, "", "", nil, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	worker.OnRunnerTaskCompleted(domain.RunnerTask{ID: cleanup.ID, RunID: run.ID, Action: cleanup.Action, Status: domain.RunnerTaskSuccess})
	wait("remote cleanup did not release cancelled run admission", func() bool {
		current, ok := runs.RunState(run.ID)
		return ok && current.AdmissionState == "released"
	})
	// A Runner error can quote its process output. Its text cannot authorize
	// the success edge of the command, even if it resembles CLI telemetry.
	dispatch.DispatchKey = "script-failed-with-missing-result-text"
	run, err = worker.StartDispatchedRun(ctx, workflowID, "failed command fixture", nil, ec, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	command = claim("terminal", "")
	if err := runners.StartRunnerTask(command.ID, runnerID, command.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	const missingResult = "command aborted without a terminal result"
	exitCode := 23
	if err := runners.CompleteRunnerTask(command.ID, runnerID, command.Attempt, domain.RunnerTaskFailed,
		&exitCode, "", missingResult, nil, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	worker.NotifyRunnerTaskChanged(command.ID)
	wait("failed Runner result did not settle", func() bool {
		current, ok := runs.RunState(run.ID)
		return ok && (domain.TerminalRunStatus(current.Status) || current.Status == "waiting") && current.OwnerInstanceID == ""
	})
	failed, ok := runs.RunState(run.ID)
	if !ok || failed.Status != "failed" {
		t.Fatalf("failed Runner task settled the Run as %q, want failed", failed.Status)
	}
	failedStep, skippedApproval := failed.Nodes[node.ID], failed.Nodes[approval.ID]
	if failedStep == nil || failedStep.Status != "failed" || failedStep.Attempt != 1 {
		t.Fatalf("Runner failure did not settle the original attempt: %+v", failedStep)
	}
	if !strings.HasSuffix(failedStep.Error, ": "+missingResult) {
		t.Fatalf("command failure lost its scoped diagnostic: %q", failedStep.Error)
	}
	if skippedApproval == nil || skippedApproval.Status == "waiting_approval" || skippedApproval.Attempt != 0 {
		t.Fatalf("failed command reached downstream approval: %+v", skippedApproval)
	}
	storedTask, found := runners.RunnerTask(command.ID)
	if !found || storedTask.Status != domain.RunnerTaskFailed || storedTask.ExitCode == nil || *storedTask.ExitCode != exitCode {
		t.Fatalf("Runner failure receipt was not preserved for attempt %d", command.Attempt)
	}
	cleanup = claim("terminal", domain.RunnerTaskActionCleanupRun)
	if err := runners.CompleteRunnerTask(cleanup.ID, runnerID, cleanup.Attempt, domain.RunnerTaskSuccess,
		&zero, "", "", nil, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	worker.OnRunnerTaskCompleted(domain.RunnerTask{ID: cleanup.ID, RunID: run.ID, Action: cleanup.Action, Status: domain.RunnerTaskSuccess})
	wait("remote cleanup did not release failed run admission", func() bool {
		current, ok := runs.RunState(run.ID)
		return ok && current.AdmissionState == "released"
	})
	rule := domain.RuleDefinition{ID: "mongo-role-rule", Name: "Mongo rule", ProjectID: projectID, Content: "Use the submitted fixture inputs"}
	if err := assets.PutRule(rule); err != nil {
		t.Fatal(err)
	}
	role := domain.AgentDefinition{ID: "mongo-native-agent", Name: "Mongo native role", ProjectID: projectID,
		ExecutorID: "codex", Prompt: "Read the fixture and submit", Rules: []string{rule.ID}}
	if err := assets.SaveAgent(role, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	roleWorkflow, err := workflows.SaveWorkflow(domain.WorkflowDefinition{ID: "mongo-native-role-flow", Name: "Fixed local Agent",
		ProjectID: projectID, SandboxProfileID: sandboxID, Nodes: []domain.WorkflowNode{
			{ID: "role-step", Name: "Role step", Type: "agent", AgentID: role.ID},
		}})
	if err != nil {
		t.Fatal(err)
	}
	dispatch.DispatchKey = "native-role-fixture"
	run, err = worker.StartDispatchedRun(ctx, roleWorkflow.ID, "fixture role input", nil, ec, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	agentTask := claim("codex", "")
	agentInvocation := agentTask.Invocation
	if agentInvocation == nil || agentInvocation.CredentialSource != domain.RuntimeAuthLocal || agentInvocation.CodexAPIKey != "" ||
		agentInvocation.Agent.ID != role.ID || len(agentInvocation.Assets.Rules) != 1 || agentInvocation.Assets.Rules[0].ID != rule.ID ||
		agentInvocation.GateResultPath == "" {
		t.Fatal("local-auth Runner invocation did not load the scoped role and rule safely")
	}
	// Drive the real persistence protocol without requiring a model account.
	if err := runners.StartRunnerTask(agentTask.ID, runnerID, agentTask.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	outputs := &domain.RunnerTaskOutputs{Files: map[string]string{agentInvocation.GateResultPath: `{"decision":"pass","reason":"fixture Runner receipt"}`}}
	if err := runners.CompleteRunnerTask(agentTask.ID, runnerID, agentTask.Attempt, domain.RunnerTaskSuccess,
		&zero, "fixture model output", "", nil, outputs, time.Now()); err != nil {
		t.Fatal(err)
	}
	worker.NotifyRunnerTaskChanged(agentTask.ID)
	wait("local-auth Agent receipt did not settle the workflow", func() bool {
		current, ok := runs.RunState(run.ID)
		return ok && current.Status == "succeeded" && current.Nodes["role-step"].GateResult != nil &&
			current.Nodes["role-step"].GateResult.Decision == "pass"
	})
}
