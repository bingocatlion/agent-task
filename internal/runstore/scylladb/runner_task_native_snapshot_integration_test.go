// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionRunnerTaskNativeSnapshotReplaysHistoricalBytes(t *testing.T) {
	ctx, first, peer, _ := testScyllaRunnerTasks(t)
	const runner = "scylla-task-runner-a"
	task := scriptTaskFixture("old-native-task-snapshot", runner, "old-native-run", 1)

	// Write an actual pre-v7 task shape before exercising the current
	// enqueue/recovery command from an independent Scylla connection.
	oldShape := struct {
		Command, Workspace string
		Sandbox            *domain.RunnerSandboxSpec
		Invocation         *domain.RunnerInvocation
	}{task.Command, task.Workspace, task.Sandbox, task.Invocation}
	oldBytes, err := json.Marshal(oldShape)
	if err != nil {
		t.Fatal(err)
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	staged := scyllaTaskRow{id: task.ID, runner: task.RunnerID, run: task.RunID, node: task.NodeID, provider: task.Provider,
		status: taskPreparing, maxAttempts: 1, created: now, updated: now, version: 1, operation: op, input: oldBytes}
	if applied, err := first.stageTask(ctx, staged); err != nil || !applied {
		t.Fatalf("stage an existing historical task: applied=%t err=%v", applied, err)
	}
	task.ProjectCredentialIDs = []string{}
	task.Sandbox.Requirements = &domain.RunnerSandboxRequirements{CLIStates: []domain.RunnerCLIStateRequirement{}}
	if err := peer.PutRunnerTask(task); err != nil {
		t.Fatalf("new enqueue could not resume the historical snapshot: %v", err)
	}
	if err := first.PutRunnerTask(task); err != nil {
		t.Fatalf("historical enqueue replay did not reconcile: %v", err)
	}
	row, err := peer.readTask(ctx, task.ID, true)
	if err != nil || row.status != domain.RunnerTaskQueued || !bytes.Equal(row.input, oldBytes) {
		t.Fatalf("recovery rewrote historical bytes or left queue unpublished: %v", err)
	}
	if task.Sandbox.Requirements == nil {
		t.Fatal("queue normalization mutated the caller's sandbox specification")
	}
	claimed, found, err := first.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), 15*time.Second, true)
	if err != nil || !found || claimed.ID != task.ID || claimed.Attempt != 1 ||
		len(claimed.ProjectCredentialIDs) != 0 || claimed.Sandbox == nil || claimed.Sandbox.Requirements != nil {
		t.Fatalf("historical queue entry did not retain old native claim behavior: %v", err)
	}
}

func TestScyllaExecutionRunnerTaskNativeSnapshotKeepsBindingsAndScrubsClaimSecrets(t *testing.T) {
	ctx, first, peer, _ := testScyllaRunnerTasks(t)
	const runner = "scylla-task-runner-a"
	task := scriptTaskFixture("frozen-native-task", runner, "frozen-run", 1)
	task.Sandbox.Profile.Environment = map[string]string{"FIXTURE_REGION": "shanghai", "FIXTURE_MULTILINE": "first\nsecond"}
	task.Sandbox.Requirements = &domain.RunnerSandboxRequirements{}
	task.ProjectCredentialIDs = []string{"credential-order-b", "credential-order-a"}
	task.ProjectCredentialEnv = map[string]string{"FIXTURE_API_KEY": "synthetic-bound-value"}
	task.GitSSHKnownHosts = &domain.GitSSHKnownHosts{Entries: "synthetic-claim-host"}
	task.Invocation.GitSSHKeys = map[string]string{"ssh://git.example.com/fixture": "synthetic-claim-ssh-key"}
	task.Invocation.GitHTTPCredentials = map[string]domain.GitHTTPExecutionCredential{
		"git.example.com": {Token: "synthetic-claim-http-token"},
	}
	task.Invocation.GitHTTPSOrigins = map[string][]string{"git.example.com": {"192.0.2.10"}}
	if err := first.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	raw, err := peer.readTask(ctx, task.ID, true)
	if err != nil || !bytes.Contains(raw.input, []byte("credential-order-b")) ||
		!bytes.Contains(raw.input, []byte("FIXTURE_REGION")) || bytes.Contains(raw.input, []byte("synthetic-")) ||
		bytes.Contains(raw.input, []byte("git.example.com")) || bytes.Contains(raw.input, []byte("projectCredentialEnv")) {
		t.Fatalf("raw frozen snapshot did not isolate references and ordinary configuration from claim secrets: %v", err)
	}

	replay := task
	replay.ProjectCredentialEnv = map[string]string{"FIXTURE_API_KEY": "synthetic-rotated-value"}
	replay.GitSSHKnownHosts = nil
	if err := peer.PutRunnerTask(replay); err != nil {
		t.Fatalf("claim-only value change modified durable task identity: %v", err)
	}
	changedIDs := task
	changedIDs.ProjectCredentialIDs = []string{"credential-order-a", "credential-order-b"}
	if err := peer.PutRunnerTask(changedIDs); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("changed ordered binding references were allowed to replace the snapshot: %v", err)
	}
	changedEnv := task
	spec := *task.Sandbox
	spec.Profile.Environment = maps.Clone(task.Sandbox.Profile.Environment)
	spec.Profile.Environment["FIXTURE_REGION"] = "different-region"
	changedEnv.Sandbox = &spec
	if err := peer.PutRunnerTask(changedEnv); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("changed sandbox environment was allowed to replace the snapshot: %v", err)
	}
	if wrong, found, err := peer.ClaimRunnerTask("scylla-task-runner-b", []string{"terminal"}, time.Now(), 15*time.Second, true); err != nil || found {
		t.Fatalf("different Runner received a task pinned to the original machine: id=%s found=%t err=%v", wrong.ID, found, err)
	}
	claimed, found, err := peer.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), 15*time.Second, true)
	if err != nil || !found || claimed.ID != task.ID || claimed.LeaseOwner != task.RunnerID ||
		!slices.Equal(claimed.ProjectCredentialIDs, task.ProjectCredentialIDs) ||
		claimed.Sandbox == nil || claimed.Sandbox.Requirements != nil || !maps.Equal(claimed.Sandbox.Profile.Environment, task.Sandbox.Profile.Environment) ||
		len(claimed.ProjectCredentialEnv) != 0 || claimed.GitSSHKnownHosts != nil || claimed.Invocation == nil ||
		len(claimed.Invocation.GitSSHKeys) != 0 || len(claimed.Invocation.GitHTTPCredentials) != 0 || len(claimed.Invocation.GitHTTPSOrigins) != 0 {
		t.Fatalf("claim did not preserve the intended native binding snapshot: %v", err)
	}
	if after, err := first.readTask(ctx, task.ID, true); err != nil || !bytes.Equal(after.input, raw.input) {
		t.Fatalf("claim rewrote the immutable input payload: %v", err)
	}
	if control, found := first.RunnerTaskControl(task.ID); !found || len(control.ProjectCredentialIDs) != 0 || control.Sandbox != nil {
		t.Fatal("lean task control read hydrated credential or sandbox configuration")
	}
}

func TestScyllaExecutionRunnerTaskNativeSnapshotRejectsUnsupportedInputs(t *testing.T) {
	ctx, first, peer, _ := testScyllaRunnerTasks(t)
	const runner = "scylla-task-runner-a"
	cases := []struct {
		name   string
		change func(*domain.RunnerTask)
	}{
		{"missing-run", func(task *domain.RunnerTask) { task.RunID, task.Invocation.RunID = "", "" }},
		{"missing-node", func(task *domain.RunnerTask) { task.NodeID, task.Invocation.NodeID = "", "" }},
		{"missing-runner", func(task *domain.RunnerTask) { task.RunnerID = "" }},
		{"missing-invocation", func(task *domain.RunnerTask) { task.Invocation = nil }},
		{"cross-run-invocation", func(task *domain.RunnerTask) { task.Invocation.RunID = "another-run" }},
		{"cross-node-invocation", func(task *domain.RunnerTask) { task.Invocation.NodeID = "another-node" }},
		{"unequal-id-normalization", func(task *domain.RunnerTask) { task.ProjectCredentialIDs = []string{" padded"} }},
		{"duplicate-binding", func(task *domain.RunnerTask) { task.ProjectCredentialIDs = []string{"duplicate", "duplicate"} }},
		{"too-many-bindings", func(task *domain.RunnerTask) { task.ProjectCredentialIDs = make([]string, 17) }},
		{"dynamic-loader", setTaskFixtureEnv("dYlD_INSERT_LIBRARIES", "synthetic-flag")},
		{"launcher-charset", setTaskFixtureEnv("GCONV_PATH", "synthetic-flag")},
		{"launcher-allocator", setTaskFixtureEnv("MallocStackLoggingDirectory", "synthetic-flag")},
		{"launcher-shell", setTaskFixtureEnv("BASH_ENV", "synthetic-flag")},
		{"launch-env-invalid", setTaskFixtureEnv("invalid=key", "synthetic-value")},
		{"launch-value-nul", setTaskFixtureEnv("FIXTURE_VALUE", "invalid\x00value")},
		{"launch-value-invalid-utf8", setTaskFixtureEnv("FIXTURE_VALUE", string([]byte{0xff}))},
		{"launch-value-too-big", setTaskFixtureEnv("FIXTURE_VALUE", strings.Repeat("x", taskSnapshotLimit))},
		{"launch-name-case-collision", func(task *domain.RunnerTask) {
			task.Sandbox.Profile.Environment = map[string]string{"Case": "a", "case": "b"}
		}},
		{"private-home", func(task *domain.RunnerTask) {
			task.Sandbox.Requirements = &domain.RunnerSandboxRequirements{PrivateHome: true}
		}},
		{"cli-state", func(task *domain.RunnerTask) {
			task.Sandbox.Requirements = &domain.RunnerSandboxRequirements{CLIStates: []domain.RunnerCLIStateRequirement{{Directory: ".cli"}}}
		}},
		{"docker-driver", func(task *domain.RunnerTask) { task.Sandbox.Profile.Driver = domain.SandboxDriverDocker }},
		{"embedded-dockerfile", func(task *domain.RunnerTask) { task.Sandbox.Profile.Dockerfile = &domain.SandboxDockerfile{} }},
		{"docker-settings", func(task *domain.RunnerTask) { task.Sandbox.Profile.DockerfileID = "fixture-dockerfile" }},
		{"unenforced-network-isolation", func(task *domain.RunnerTask) { task.Sandbox.Profile.NetworkDisabled = true }},
		{"unenforced-readonly-root", func(task *domain.RunnerTask) { task.Sandbox.Profile.ReadOnlyRootFS = true }},
		{"provider-key", func(task *domain.RunnerTask) { task.Invocation.CodexAPIKey = "synthetic-provider-token" }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			task := scriptTaskFixture("unsupported-"+test.name, runner, "valid-run", 1)
			task.ProjectCredentialIDs = []string{"valid-credential-id"}
			test.change(&task)
			if err := first.PutRunnerTask(task); !errors.Is(err, ErrRunnerTaskUnsupported) {
				t.Fatalf("unsupported configuration did not fail validation: %v", err)
			}
			if row, err := peer.readTask(ctx, task.ID, true); err != nil || row.version != 0 {
				t.Fatalf("invalid task wrote an authoritative row: version=%d err=%v", row.version, err)
			}
		})
	}
}

func setTaskFixtureEnv(name, value string) func(*domain.RunnerTask) {
	return func(task *domain.RunnerTask) {
		task.Sandbox.Profile.Environment = map[string]string{name: value}
	}
}
