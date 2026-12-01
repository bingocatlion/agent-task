// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path"

	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestMantisHubDispatchThroughRunner(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "success")
}

func TestMantisHubDispatchRecoversRunnerAfterLostReceipt(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "lost-receipt")
}

func TestMantisHubDispatchBlocksAfterRunnerFailure(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "failure")
}

func TestMantisHubDispatchBlocksAfterRunnerConfirmsCancellation(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "cancel")
}

func TestMantisHubAutomaticDispatchRecoversAfterRestart(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "automatic")
}

func testMantisHubDispatchThroughRunner(t *testing.T, scenario string) {
	t.Helper()
	loseReceipt := scenario == "lost-receipt"
	automatic := scenario == "automatic"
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
	script, wantRun, wantTask, wantRunner := "printf '%s\\n' "+marker, "succeeded", "review", domain.RunnerTaskSuccess
	switch scenario {
	case "failure":
		script += "\nexit 3"
		wantRun, wantTask, wantRunner = "failed", "blocked", domain.RunnerTaskFailed
	case "cancel":
		script += "\nexec sleep 18"
		wantRun, wantTask, wantRunner = "cancelled", "blocked", domain.RunnerTaskCanceled
	}
	if err := store.PutProject(domain.Project{ID: project, Key: project, Name: "Mantis acceptance", OwnerID: user.ID}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutWorkflow(domain.WorkflowDefinition{
		ID: workflow, Name: "Mantis acceptance", ProjectID: project, SandboxProfileID: "test-native",
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Name: "Run proof", Type: "script", ScriptLanguage: "shell", Script: script, MaxAttempts: 1},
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

	verifySDK := scenario == "success" && os.Getenv("MANTIS_SDK_CONTRACT") == "1"
	verifyZYMI := scenario == "success" && os.Getenv("MANTIS_ZYMI_WORKSPACE_BIN") != ""
	timeout := 45 * time.Second
	if verifySDK || verifyZYMI {
		timeout = 3 * time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	wrongRunner, err := json.Marshal(map[string]string{
		"projectId": project, "workflowId": workflow, "input": "wrong Runner test", "runnerId": "missing-runner",
	})
	if err != nil {
		t.Fatal(err)
	}
	denied, err := http.NewRequestWithContext(ctx, http.MethodPost, platform.URL+"/api/runs", strings.NewReader(string(wrongRunner)))
	if err != nil {
		t.Fatal(err)
	}
	denied.Header.Set("Authorization", "Bearer "+platformToken)
	denied.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(denied)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("invalid explicit Runner returned HTTP %d instead of 403", response.StatusCode)
	}
	platformURL := platform.URL
	var discarded atomic.Bool
	var createRequests atomic.Int32
	var ready atomic.Bool
	var readinessChecks atomic.Int32
	var schedulerKey atomic.Pointer[string]
	if loseReceipt || automatic {
		upstream, err := url.Parse(platform.URL)
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(upstream)
		forward := proxy.Director
		proxy.Director = func(r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/api/runs/dispatch" {
				createRequests.Add(1)
			}
			if automatic && strings.HasPrefix(r.URL.Path, "/api/runs/by-dispatch-key/") {
				key := path.Base(r.URL.Path)
				schedulerKey.Store(&key)
			}
			forward(r)
		}
		proxy.ModifyResponse = func(r *http.Response) error {
			if r.Request.Method == http.MethodPost && r.Request.URL.Path == "/api/runs/dispatch" &&
				r.StatusCode == http.StatusCreated && discarded.CompareAndSwap(false, true) {
				return errors.New("fixture discarded a committed run response")
			}
			return nil
		}
		proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
			w.WriteHeader(http.StatusBadGateway)
		}
		var gatewayHandler http.Handler = proxy
		if automatic {
			gatewayHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Path == "/api/runners" {
					readinessChecks.Add(1)
					if !ready.Load() {
						if _, err := w.Write([]byte(`[]`)); err != nil {
							t.Error(err)
						}
						return
					}
				}
				proxy.ServeHTTP(w, r)
			})
		}
		gateway := httptest.NewServer(gatewayHandler)
		t.Cleanup(gateway.Close)
		platformURL = gateway.URL
	}
	root := t.TempDir()
	const ownerKey = "mantis-runner-acceptance-hub-owner-key"
	env := append(os.Environ(), "MANTIS_OWNER_TOKEN="+ownerKey, "MANTIS_TOKEN=", "MANTIS_LOOPFORGE_TOKEN=")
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
	startHub := func() (string, func()) {
		t.Helper()
		hub := exec.CommandContext(ctx, binary, "serve", "-db", db, "-listen", "127.0.0.1:0", "-print-address", "-parent-stdin")
		hub.Env = append(append([]string(nil), env...), "MANTIS_LOOPFORGE_URL="+platformURL, "MANTIS_LOOPFORGE_TOKEN="+platformToken)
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
		stop := sync.OnceFunc(func() {
			if err := stdin.Close(); err != nil {
				t.Error(err)
			}
			if err := hub.Wait(); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(stop)
		address, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return "http://" + strings.TrimSpace(address), stop
	}
	hubURL, stopHub := startHub()
	defer func() { stopHub() }()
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
		ID    string `json:"agent_id"`
	}
	if err := json.Unmarshal(runHub("", "agent", "-url", hubURL, "-project", "demo", "-name", "dispatcher"), &agent); err != nil || agent.Token == "" {
		t.Fatal("could not get Hub Agent credential")
	}
	var binding struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(runHub("", "dispatch-bind", "-url", hubURL, "-project", "demo", "-loopforge-url", platformURL,
		"-loopforge-project", project, "-workflow", workflow, "-runner", machine.ID), &binding); err != nil || binding.ID == "" {
		t.Fatalf("unexpected Runner binding: %+v (%v)", binding, err)
	}
	var receipt struct {
		TaskID string `json:"task_id"`
		RunID  string `json:"run_id"`
		Status string `json:"status"`
		Key    string `json:"dispatch_key"`
	}
	callHub := func(method, endpoint, token string, payload any, result any) {
		t.Helper()
		input, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, method, hubURL+"/api/hub/v1"+endpoint, strings.NewReader(string(input)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		decodeErr := json.NewDecoder(res.Body).Decode(result)
		if err := res.Body.Close(); err != nil {
			t.Fatal(err)
		}
		if decodeErr != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("unexpected Hub response for %s: HTTP %d, %+v, %v", endpoint, res.StatusCode, result, decodeErr)
		}
	}
	submit := func() {
		t.Helper()
		input := map[string]string{"project": "demo", "change": "runner", "request_id": "physical-runner", "base_url": platformURL, "platform_project": project, "workflow_id": workflow}
		callHub(http.MethodPost, "/dispatches/submit", agent.Token, input, &receipt)
		if receipt.Key == "" {
			t.Fatalf("dispatch receipt omitted its key: %+v", receipt)
		}
	}
	var lostKey, committedID string
	if loseReceipt {
		submit()
		if !discarded.Load() || receipt.Status != "unresolved" || receipt.RunID != "" {
			t.Fatalf("Hub did not record an unconfirmed submission after losing the response: %+v", receipt)
		}
		runs, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: project}, "")
		if err != nil || len(runs) != 1 {
			t.Fatalf("expected one committed execution before Hub restart, got %d (%v)", len(runs), err)
		}
		lostKey, committedID = receipt.Key, runs[0].ID
		stopHub()
		hubURL, stopHub = startHub()
	}
	args := []string{"dispatch", "-url", hubURL, "-project", "demo", "-change", "runner", "-request-id", "physical-runner",
		"-loopforge-url", platformURL, "-loopforge-project", project, "-workflow", workflow, "-poll-interval", "200ms", "-timeout", "30s"}
	if automatic {
		var task struct {
			Status  string `json:"status"`
			Attempt int    `json:"attempt"`
		}
		checkTask := func() { callHub(http.MethodGet, "/projects/demo/tasks/"+imported[0].ID, ownerKey, nil, &task) }
		var policy struct {
			Enabled bool `json:"enabled"`
		}
		callHub(http.MethodGet, "/projects/demo/dispatch-auto", ownerKey, nil, &policy)
		checkTask()
		if policy.Enabled || task.Status != "todo" || task.Attempt != 0 {
			t.Fatalf("project should default to manual: policy=%+v task=%+v", policy, task)
		}
		callHub(http.MethodPost, "/dispatches/auto-policy", ownerKey, map[string]any{
			"project": "demo", "binding_id": binding.ID, "agent_id": agent.ID, "enabled": true,
		}, &policy)
		waitFor(t, 5*time.Second, "automatic dispatcher to check unavailable Runner", func() bool { return readinessChecks.Load() > 0 })
		checkTask()
		if task.Status != "todo" || task.Attempt != 0 || createRequests.Load() != 0 {
			t.Fatalf("a missing Runner consumed a task: %+v", task)
		}
		ready.Store(true)
		waitFor(t, 8*time.Second, "automatic platform commit with lost response", discarded.Load)
		before, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: project}, "")
		key := schedulerKey.Load()
		if err != nil || len(before) != 1 || key == nil {
			t.Fatalf("expected one committed automatic run: %+v (%v)", before, err)
		}
		callHub(http.MethodPost, "/dispatches/auto-policy", ownerKey, map[string]any{"project": "demo", "enabled": false}, &policy)
		var next []struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(runHub("", "import", "-url", hubURL, "-project", "demo", "-change", "extra", "-file", checklist), &next); err != nil || len(next) != 1 {
			t.Fatalf("could not import a waiting task: %+v (%v)", next, err)
		}
		stopHub()
		hubURL, stopHub = startHub()
		waitFor(t, 8*time.Second, "automatic reconciliation after Hub restart", func() bool { checkTask(); return task.Status == "review" })
		receipt.Status, receipt.TaskID, receipt.RunID, receipt.Key = "succeeded", imported[0].ID, before[0].ID, *key
		callHub(http.MethodGet, "/projects/demo/tasks/"+next[0].ID, ownerKey, nil, &task)
		if task.Status != "todo" || task.Attempt != 0 || createRequests.Load() != 1 {
			t.Fatalf("disabled scheduling started another task or duplicated a request: %+v, starts=%d", task, createRequests.Load())
		}
	} else if wantRun == "succeeded" {
		first := runHub(agent.Token, args...)
		if err := json.Unmarshal(first, &receipt); err != nil {
			t.Fatalf("unexpected receipt: %s, %v", first, err)
		}
		if duplicate := runHub(agent.Token, args...); string(duplicate) != string(first) {
			t.Fatalf("dispatch replay changed the receipt: %s", duplicate)
		}
	} else if scenario == "cancel" {
		submit()
		waitFor(t, 8*time.Second, "Runner active before cancellation", func() bool {
			for _, task := range store.RunnerTasks() {
				if task.RunID == receipt.RunID && task.Action == "" && task.Status == domain.RunnerTaskRunning {
					return true
				}
			}
			return false
		})
		requestControl := func(action string) {
			out := runHub("", "dispatch-reconcile", "-url", hubURL, "-project", "demo", "-request-id", "physical-runner", "-action", action)
			if err := json.Unmarshal(out, &receipt); err != nil {
				t.Fatalf("control response: %s (%v)", out, err)
			}
		}
		requestControl("cancel")
		if receipt.Status != "running" {
			t.Fatalf("initial cancellation response must remain pending until Runner stops: %+v", receipt)
		}
		waitFor(t, 10*time.Second, "Runner cancellation confirmation", func() bool {
			requestControl("inspect")
			return receipt.Status == "cancelled"
		})
	} else {
		waitFor(t, 10*time.Second, "Runner failure recorded by Hub", func() bool {
			submit()
			return receipt.Status == "failed"
		})
	}
	if receipt.TaskID != imported[0].ID || receipt.Status != wantRun || receipt.RunID == "" {
		t.Fatalf("unexpected receipt: %+v, expected %s", receipt, wantRun)
	}
	if loseReceipt && (receipt.Key != lostKey || receipt.RunID != committedID || createRequests.Load() != 1) {
		t.Fatalf("Hub did not recover committed dispatch %s and run %s with a single create request: %+v", lostKey, committedID, receipt)
	}
	run, ok := store.Run(receipt.RunID)
	if !ok || run.ExecutionContext.ExecutionRunnerID != machine.ID || !run.ExecutionContext.ExecutionPinned || run.Status != wantRun || !strings.Contains(run.Input, receipt.TaskID) {
		t.Fatalf("unexpected LoopForge execution: %+v", run)
	}
	executions := 0
	for _, task := range store.RunnerTasks() {
		if task.RunID != receipt.RunID || task.Action != "" {
			continue
		}
		executions++
		if task.Provider != "terminal" || task.Status != wantRunner || (wantRun == "succeeded" && !strings.Contains(task.Result, marker)) {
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
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	var result struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Notes  []struct {
			Body string `json:"body"`
		} `json:"notes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil || resp.StatusCode != http.StatusOK || result.ID != receipt.TaskID ||
		result.Status != wantTask || len(result.Notes) != 1 || (wantTask == "review" && !strings.Contains(result.Notes[0].Body, marker)) ||
		!strings.Contains(result.Notes[0].Body, receipt.RunID) {
		t.Fatalf("original task did not receive the Runner evidence in %s: %+v, %v", wantTask, result, err)
	}
	final, err := os.ReadFile(checklist)
	if err != nil || string(final) != content {
		t.Fatalf("awaiting review should leave the source checklist pending: %s, %v", final, err)
	}
	if verifySDK || verifyZYMI {
		target := mantisAcceptancePlatform{
			url: platformURL, token: platformToken, project: project, workflow: workflow,
			runner: machine.ID, existingRun: receipt.RunID, existingKey: receipt.Key,
		}
		wantRuns := 1
		if verifySDK {
			verifyMantisSDKContract(t, ctx, db, hubURL, runHub, target)
			wantRuns++
		}
		if verifyZYMI {
			verifyZYMIPilot(t, ctx, target, hubURL, ownerKey)
			wantRuns++
		}
		runs, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: project}, "")
		if err != nil || len(runs) != wantRuns {
			t.Fatalf("expected %d runs after replay checks, got %d (%v)", wantRuns, len(runs), err)
		}
	}
	t.Logf("one terminal Runner task executed on %s; dispatch %s, run %s (%s) and Hub task %s (%s): %s", machine.Name, receipt.Key, receipt.RunID, wantRun, receipt.TaskID, wantTask, result.Notes[0].Body)
}
