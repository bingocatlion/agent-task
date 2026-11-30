// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestMantisHubDispatchThroughRunner(t *testing.T) {
	binary := os.Getenv("MANTIS_HUB_BIN")
	if binary == "" {
		t.Skip("build mantis-hub and set MANTIS_HUB_BIN for the two-module acceptance")
	}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	platform, store, _ := newDaemonTestServer(t)
	if err := store.PutUser(domain.User{LoginName: "mantis-acceptance"}); err != nil {
		t.Fatal(err)
	}
	user, ok := store.UserByLoginName("mantis-acceptance")
	if !ok {
		t.Fatal("LoopForge acceptance user was not created")
	}
	const project = "mantis-platform-acceptance"
	const workflow = "mantis-runner-proof"
	const marker = "mantis-actual-terminal-runner-output"
	if err := store.PutProject(domain.Project{ID: project, Key: project, Name: "Mantis acceptance", OwnerID: user.ID}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutWorkflow(domain.WorkflowDefinition{
		ID: workflow, Name: "Mantis acceptance", ProjectID: project, SandboxProfileID: "test-native",
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Name: "Run proof", Type: "script", ScriptLanguage: "shell", Script: "printf '%s\\n' " + marker, MaxAttempts: 1},
		},
	}); err != nil {
		t.Fatal(err)
	}
	const platformToken = "afp_mantis_runner_acceptance_test_token"
	sum := sha256.Sum256([]byte(platformToken))
	if err := store.PutAPIToken(domain.APIToken{ID: "mantis-acceptance-token", UserID: user.ID, TokenHash: hex.EncodeToString(sum[:])}); err != nil {
		t.Fatal(err)
	}
	machine, _ := startPoolRunnerWithConfig(t, store, Config{
		ServerURL: platform.URL, BootstrapToken: "boot-secret", Name: "mantis-acceptance-runner", MaxConcurrency: 1,
		StatePath: filepath.Join(t.TempDir(), "runner.json"), DefaultWorkspaceRoot: filepath.Join(t.TempDir(), "runner-workspace"),
		HeartbeatInterval: time.Second, LongPollTimeout: 2 * time.Second,
	})
	machine.OwnerUserID = user.ID
	if err := store.PutRunner(machine); err != nil {
		t.Fatal(err)
	}
	if err := store.SetRunnerSharedProjects(machine.ID, user.ID, []string{project}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetProjectDefaultRunner(user.ID, project, machine.ID); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	root := t.TempDir()
	const ownerKey = "mantis-runner-acceptance-hub-owner-key"
	env := append(os.Environ(), "MANTIS_OWNER_TOKEN="+ownerKey, "MANTIS_TOKEN=", "MANTIS_LOOPFORGE_TOKEN="+platformToken)
	db := filepath.Join(root, "hub.sqlite")
	runHub := func(token string, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = append(append([]string(nil), env...), "MANTIS_TOKEN="+token)
		out, err := cmd.CombinedOutput()
		if err != nil {
			if args[0] == "dispatch" {
				runs, _ := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: project}, "")
				for _, summary := range runs {
					run, _ := store.Run(summary.ID)
					for id, node := range run.Nodes {
						t.Logf("LoopForge run %s on %s node %s: %s (%s)", run.ID, run.ExecutionContext.ExecutionRunnerID, id, node.Status, node.Error)
					}
					for _, event := range run.Events {
						t.Logf("LoopForge event for %s: %+v", run.ID, event)
					}
				}
			}
			t.Fatalf("mantis-hub %s: %v\n%s", args[0], err, out)
		}
		return out
	}
	runHub("", "init", "-db", db)
	hub := exec.CommandContext(ctx, binary, "serve", "-db", db, "-listen", "127.0.0.1:0", "-print-address", "-parent-stdin")
	hub.Env = env
	hub.Stderr = os.Stderr
	stdin, err := hub.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := hub.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := hub.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close(); _ = hub.Wait() }()
	address, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	hubURL := "http://" + strings.TrimSpace(address)
	runHub("", "project", "-url", hubURL, "-project", "demo")
	checklist := filepath.Join(root, "tasks.md")
	content := "## 1. Acceptance\n- [ ] 1.1 Execute via the assigned runner\n"
	if err := os.WriteFile(checklist, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	var imported []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(runHub("", "import", "-url", hubURL, "-project", "demo", "-change", "runner", "-file", checklist), &imported); err != nil || len(imported) != 1 {
		t.Fatalf("imported tasks: %v, %v", imported, err)
	}
	var agent struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(runHub("", "agent", "-url", hubURL, "-project", "demo", "-name", "dispatcher"), &agent); err != nil || agent.Token == "" {
		t.Fatal("could not get Hub Agent credential")
	}
	args := []string{"dispatch", "-url", hubURL, "-project", "demo", "-change", "runner", "-request-id", "physical-runner",
		"-loopforge-url", platform.URL, "-loopforge-project", project, "-workflow", workflow, "-poll-interval", "200ms", "-timeout", "30s"}
	var receipt struct {
		TaskID string `json:"task_id"`
		RunID  string `json:"run_id"`
		Status string `json:"status"`
	}
	first := runHub(agent.Token, args...)
	if err := json.Unmarshal(first, &receipt); err != nil || receipt.TaskID != imported[0].ID || receipt.Status != "succeeded" || receipt.RunID == "" {
		t.Fatalf("unexpected receipt: %s, %v", first, err)
	}
	if duplicate := runHub(agent.Token, args...); string(duplicate) != string(first) {
		t.Fatalf("dispatch replay changed the receipt: %s", duplicate)
	}
	run, ok := store.Run(receipt.RunID)
	if !ok || run.ExecutionContext.ExecutionRunnerID != machine.ID || run.Status != "succeeded" || !strings.Contains(run.Input, receipt.TaskID) {
		t.Fatalf("unexpected LoopForge execution: %+v", run)
	}
	executions := 0
	for _, task := range store.RunnerTasks() {
		if task.RunID != receipt.RunID || task.Action != "" {
			continue
		}
		executions++
		if task.Provider != "terminal" || task.Status != domain.RunnerTaskSuccess || !strings.Contains(task.Result, marker) {
			t.Fatalf("Runner did not execute the terminal fixture: %+v", task)
		}
	}
	runs, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: project}, "")
	if err != nil || len(runs) != 1 || executions != 1 {
		t.Fatalf("want one upstream run and execution, got %d and %d: %v", len(runs), executions, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, hubURL+"/api/hub/v1/projects/demo/tasks/"+receipt.TaskID, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+ownerKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Notes  []struct {
			Body string `json:"body"`
		} `json:"notes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil || resp.StatusCode != http.StatusOK || result.ID != receipt.TaskID ||
		result.Status != "review" || len(result.Notes) != 1 || !strings.Contains(result.Notes[0].Body, marker) ||
		!strings.Contains(result.Notes[0].Body, receipt.RunID) {
		t.Fatalf("original task did not receive the Runner evidence in review: %+v, %v", result, err)
	}
	final, err := os.ReadFile(checklist)
	if err != nil || string(final) != content {
		t.Fatalf("awaiting review should leave the source checklist pending: %s, %v", final, err)
	}
	t.Logf("one terminal Runner task executed on %s; one LoopForge run %s; original Hub task %s in review with stdout evidence", machine.Name, receipt.RunID, receipt.TaskID)
}
