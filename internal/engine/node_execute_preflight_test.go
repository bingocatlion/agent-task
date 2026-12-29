// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestNodeWorkspaceInterruptionResumesSameAttemptOnNewWorker(t *testing.T) {
	t.Parallel()
	first, store := retryEngine(t)
	second := leaseEngine(t, store, "replacement")
	first.ConfigureExecution("original", "original-host", 30*time.Second, true)
	second.ConfigureExecution("replacement", "replacement-host", 30*time.Second, true)
	node := domain.WorkflowNode{ID: "node", Name: "Workspace task", Type: "agent", MaxAttempts: 1}
	run := putPendingNodeExecution(t, store, node, domain.TelemetryContext{})
	owned, err := first.acquireLease(run)
	if err != nil {
		t.Fatal(err)
	}
	first.executeNode(t.Context(), run.ID, run.WorkflowSnapshot, node, func() error {
		return errors.New("Error response from daemon: No such exec instance: fixture")
	})
	parked := readNodeExecution(t, store, run.ID)
	if got := parked.Nodes[node.ID]; got.Status != "pending" || got.Attempt != 1 || got.Error != "" {
		t.Fatalf("interrupted workspace setup consumed the only attempt: %+v", got)
	}
	if err := store.ReleaseRunLease(run.ID, "original", owned.Generation); err != nil {
		t.Fatal(err)
	}
	released := readNodeExecution(t, store, run.ID)
	replacement, err := second.acquireLease(released)
	if err != nil {
		t.Fatal(err)
	}
	if replacement.Generation <= owned.Generation {
		t.Fatalf("replacement generation = %d, original = %d", replacement.Generation, owned.Generation)
	}
	first.executeNode(t.Context(), run.ID, run.WorkflowSnapshot, node, func() error {
		t.Fatal("old worker reached workspace setup under the replacement lease")
		return nil
	})
	second.executeNode(t.Context(), run.ID, run.WorkflowSnapshot, node, func() error {
		return errors.New("fixture workspace permission denied")
	})
	failed := readNodeExecution(t, store, run.ID)
	got := failed.Nodes[node.ID]
	if got.Status != "failed" || got.Attempt != 1 || !strings.Contains(got.Error, "fixture workspace permission denied") {
		t.Fatalf("normal failure after takeover settled the wrong attempt: %+v", got)
	}
	var interruptions, failures int
	for _, event := range failed.Events {
		if event.NodeID != node.ID {
			continue
		}
		switch event.Type {
		case "node.interrupted":
			interruptions++
		case "node.failed":
			failures++
		}
	}
	if interruptions != 1 || failures != 1 {
		t.Fatalf("interruption events = %d, failure events = %d", interruptions, failures)
	}
}

func TestNodePreflightRechecksSharedScheduleAssetsBeforeWorkspace(t *testing.T) {
	t.Parallel()
	engine, store := retryEngine(t)
	engine.ConfigureExecution("shared-worker", "shared-host", 30*time.Second, true)
	skill := domain.SkillDefinition{ID: "release-skill", Name: "Release skill", ProjectID: "source", Shared: true, Content: "Run a review"}
	if err := store.PutSkill(skill); err != nil {
		t.Fatal(err)
	}
	job := domain.ScheduleJob{
		ID: "release-job", Name: "Release job", ProjectID: "source", SkipDispatch: true,
		AssistantPrompt: "Inspect", References: []domain.AssistantReference{{Type: "skill", ID: skill.ID}},
	}
	if err := store.PutScheduleJob(job); err != nil {
		t.Fatal(err)
	}
	version, err := store.PublishSharedSchedule(job.ID, job.ProjectID, domain.SharedScheduleVersion{Name: "Published release job", Prompt: "Inspect"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ValidateSharedScheduleAssets(version); err != nil {
		t.Fatalf("the asset must be authorized when the run is queued: %v", err)
	}
	node := domain.WorkflowNode{ID: "node", Name: "Inspect", Type: "script", Script: "printf should-not-run", MaxAttempts: 1}
	run := putPendingNodeExecution(t, store, node, domain.TelemetryContext{
		ProjectID: "target", SharedScheduleID: version.ID, SharedScheduleVersion: version.Version,
	})
	skill.Shared = false
	if err := store.PutSkill(skill); err != nil {
		t.Fatal(err)
	}
	revoked := store.ValidateSharedScheduleAssets(version)
	if revoked == nil {
		t.Fatal("fixture must revoke access to the originally published skill")
	}
	if _, err := engine.acquireLease(run); err != nil {
		t.Fatal(err)
	}
	engine.executeNode(t.Context(), run.ID, run.WorkflowSnapshot, node, func() error {
		t.Fatal("workspace setup reached after shared asset was revoked")
		return nil
	})
	got := readNodeExecution(t, store, run.ID).Nodes[node.ID]
	if got.Status != "failed" || got.Error != revoked.Error() || got.SandboxID != "" {
		t.Fatalf("node after shared asset revocation = %+v", got)
	}
}

func TestSharedScheduleScriptChecksSelectedGrantAfterWorkspacePreparation(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind string
		want string
	}{
		{name: "valid script", kind: "script"},
		{name: "script after share revoked", kind: "script", want: "skill/release-skill"},
		{name: "command after version store failed", kind: "command", want: "shared_schedule_versions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, runStore := retryEngine(t)
			_, catalog := retryEngine(t)
			worker := NewWithExecutionConfiguration(runStore, runtime.NewManager(t.TempDir()), nil, nil,
				ExecutionConfiguration{SharedSchedules: catalog.CatalogRepo})
			worker.ConfigureExecution("scheduled-worker", "scheduled-host", 30*time.Second, true)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			skill := domain.SkillDefinition{ID: "release-skill", Name: "Release skill", ProjectID: "source", Shared: true, Content: "Verify the result"}
			job := domain.ScheduleJob{ID: "release-job", Name: "Release job", ProjectID: "source", SkipDispatch: true,
				AssistantPrompt: "Inspect", References: []domain.AssistantReference{{Type: "skill", ID: skill.ID}}}
			must(catalog.PutSkill(skill))
			must(catalog.PutScheduleJob(job))
			version, err := catalog.PublishSharedSchedule(job.ID, job.ProjectID, domain.SharedScheduleVersion{Name: "Published job", Prompt: "Inspect"}, 0)
			must(err)
			must(catalog.ValidateSharedScheduleAssets(version))
			const output = "shared-node-executed"
			command := "printf " + output
			node := domain.WorkflowNode{ID: "node", Name: "Inspect", Type: tc.kind, MaxAttempts: 1, ScriptLanguage: "shell", Script: command, Command: command}
			run := putPendingNodeExecution(t, runStore, node, domain.TelemetryContext{
				ProjectID: "target", SharedScheduleID: version.ID, SharedScheduleVersion: version.Version,
			})
			run.WorkflowSnapshot.SandboxProfileID = repo.TestNativeSandboxID
			must(runStore.PutRun(run))
			_, err = worker.acquireLease(run)
			must(err)
			prepared := false
			worker.executeNode(t.Context(), run.ID, run.WorkflowSnapshot, node, func() error {
				prepared = true
				switch tc.kind {
				case "command":
					return catalog.DB.Exec("ALTER TABLE shared_schedule_versions RENAME TO unavailable_shared_schedule_versions").Error
				default:
					if tc.want != "" {
						skill.Shared = false
						return catalog.PutSkill(skill)
					}
					return nil
				}
			})
			got := readNodeExecution(t, runStore, run.ID).Nodes[node.ID]
			if !prepared {
				t.Fatalf("fixture did not pass initial authorization: %+v", got)
			}
			if tc.want == "" {
				if got.Status != "succeeded" || strings.TrimSpace(got.Output) != output {
					t.Fatalf("authorized script did not execute: %+v", got)
				}
			} else if got.Status != "failed" || strings.Contains(got.Output, output) || !strings.Contains(got.Error, tc.want) {
				t.Fatalf("shared script ran or lost its authorization diagnostic: %+v", got)
			}
		})
	}
}

func TestNodePreflightRejectsProjectCredentialsOnAnOlderRunner(t *testing.T) {
	t.Parallel()
	engine, store := retryEngine(t)
	engine.ConfigureExecution("credential-worker", "credential-host", 30*time.Second, true)
	runner := domain.Runner{
		ID: "old-runner", Name: "Old Runner", Status: domain.RunnerStatusOnline,
		RunnerVersion: "0.12.0",
	}
	if err := store.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	node := domain.WorkflowNode{ID: "node", Name: "Deploy", Type: "script", Script: "printf should-not-run", MaxAttempts: 1}
	run := putPendingNodeExecution(t, store, node, domain.TelemetryContext{
		ProjectID: "project", ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runner.ID, ExecutionPinned: true,
	})
	run.WorkflowSnapshot.ProjectID = "project"
	run.WorkflowSnapshot.ProjectCredentialIDs = []string{"deployment-fixture"}
	run.WorkflowSnapshot.SandboxSnapshot = &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{
		ID: repo.TestNativeSandboxID, Name: "Native", Driver: domain.SandboxDriverNative,
	}}
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.acquireLease(run); err != nil {
		t.Fatal(err)
	}
	engine.executeNode(t.Context(), run.ID, run.WorkflowSnapshot, node)
	got := readNodeExecution(t, store, run.ID).Nodes[node.ID]
	if got.Status != "failed" || !strings.Contains(got.Error, domain.RunnerVersionProjectCredentials) || got.SandboxID != "" {
		t.Fatalf("node using an older Runner = %+v", got)
	}
}

func putPendingNodeExecution(t *testing.T, store *repo.Store, node domain.WorkflowNode, scope domain.TelemetryContext) domain.Run {
	t.Helper()
	now := time.Now().UTC()
	run := domain.Run{
		ID: "pending-node", Status: "running", ExecutionContext: scope, CreatedAt: now, UpdatedAt: now,
		WorkflowSnapshot: domain.WorkflowDefinition{ID: "preflight-workflow", Nodes: []domain.WorkflowNode{node}},
		Nodes:            map[string]*domain.NodeRun{node.ID: {NodeID: node.ID, Status: "pending"}},
	}
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	return run
}

func readNodeExecution(t *testing.T, store *repo.Store, id string) domain.Run {
	t.Helper()
	run, ok := store.Run(id)
	if !ok {
		t.Fatalf("run %s is missing", id)
	}
	return run
}
