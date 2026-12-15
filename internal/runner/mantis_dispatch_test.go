// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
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
	"agentflow/internal/repo"
)

func TestMantisHubDispatchThroughRunner(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "success")
}

func TestMantisHubDispatchThroughPostgresExecution(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_DISPATCH_RUNNER_DSN")
	if dsn == "" || os.Getenv("MANTIS_HUB_BIN") == "" {
		t.Skip("set MANTIS_HUB_BIN and MANTIS_EXECUTION_TEST_POSTGRES_DISPATCH_RUNNER_DSN")
	}
	store, err := repo.OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	testMantisHubDispatchOnExecution(t, "success", "sqlite", "", store)
}

func TestMantisHubDispatchSendsReviewNotice(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "review-notice")
}

func TestMantisPostgresDispatchSendsReviewNotice(t *testing.T) {
	testMantisHubDispatch(t, "review-notice", postgresRunnerFixture(t))
}

func TestMantisHubDispatchRecoversRunnerAfterLostReceipt(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "lost-receipt")
}

func TestMantisPostgresDispatchRecoversRunnerAfterLostReceipt(t *testing.T) {
	testMantisHubDispatch(t, "lost-receipt", postgresRunnerFixture(t))
}

func TestMantisHubDispatchRecoversRunnerInSameRequestAfterGatewayError(t *testing.T) {
	for _, scenario := range []string{"gateway-receipt", "timeout-receipt", "empty-receipt"} {
		t.Run(scenario, func(t *testing.T) { testMantisHubDispatchThroughRunner(t, scenario) })
	}
}

func TestMantisPostgresDispatchRecoversRunnerInSameRequestAfterGatewayError(t *testing.T) {
	dsn := postgresRunnerFixture(t)
	for _, scenario := range []string{"gateway-receipt", "timeout-receipt", "empty-receipt"} {
		t.Run(scenario, func(t *testing.T) { testMantisHubDispatch(t, scenario, dsn) })
	}
}

func TestMantisPostgresDispatchBlocksAfterRunnerFailure(t *testing.T) {
	testMantisHubDispatch(t, "failure", postgresRunnerFixture(t))
}

func TestMantisPostgresDispatchFencesResultAfterAgentRevocation(t *testing.T) {
	testMantisHubDispatch(t, "revoked-agent", postgresRunnerFixture(t))
}

func TestMantisPostgresDispatchRecoversCancellationAfterRestart(t *testing.T) {
	testMantisHubDispatch(t, "cancel", postgresRunnerFixture(t))
}

func TestMantisPostgresDispatchSealsCancellationBeforeCreation(t *testing.T) {
	testMantisHubDispatch(t, "seal-before-create", postgresRunnerFixture(t))
}

func TestMantisPostgresDispatchAutomaticRecoversAcrossWorkers(t *testing.T) {
	testMantisHubDispatch(t, "automatic", postgresRunnerFixture(t))
}

func runRunnerControlWithIncompleteReply(t *testing.T, hubURL string, runHub func(string, ...string) []byte, action, requestID string) []byte {
	t.Helper()
	target, err := url.Parse(hubURL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	original := make(chan []byte, 1)
	var calls atomic.Int32
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.StatusCode != http.StatusOK || calls.Add(1) != 1 {
			return nil
		}
		body, err := io.ReadAll(response.Body)
		if closeErr := response.Body.Close(); err != nil || closeErr != nil {
			return errors.Join(err, closeErr)
		}
		original <- body
		response.Body = io.NopCloser(strings.NewReader("{}"))
		response.ContentLength = 2
		response.Header.Set("Content-Length", "2")
		return nil
	}
	server := httptest.NewServer(proxy)
	defer server.Close()
	result := runHub("", "dispatch-reconcile", "-url", server.URL, "-project", "demo",
		"-request-id", "physical-runner", "-action", action, "-control-request-id", requestID)
	if calls.Load() != 2 || !bytes.Equal(bytes.TrimSpace(result), bytes.TrimSpace(<-original)) {
		t.Fatalf("%s did not recover the first committed response", action)
	}
	t.Logf("Runner %s replay recovered its committed response after a malformed acknowledgment", action)
	return result
}

func postgresRunnerFixture(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("MANTIS_POSTGRES_RUNNER_E2E_DSN")
	if dsn == "" {
		t.Skip("run the isolated PostgreSQL acceptance with MANTIS_VERIFY_REAL_RUNNER=1")
	}
	fixture, err := url.Parse(dsn)
	if err != nil || fixture.Hostname() != "127.0.0.1" || fixture.Path != "/mantis_test_runner_e2e" || fixture.Query().Get("sslmode") != "verify-full" {
		t.Fatal("the real Runner test requires its isolated loopback TLS PostgreSQL fixture")
	}
	return dsn
}

func TestMantisHubDispatchRecordsLateRunnerResultAfterLeaseExpiry(t *testing.T) {
	testMantisHubDispatchThroughRunner(t, "late-outcome")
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
	testMantisHubDispatch(t, scenario, "")
}

func testMantisHubDispatch(t *testing.T, scenario, postgresDSN string) {
	t.Helper()
	driver := "sqlite"
	if postgresDSN != "" {
		driver = "postgres"
	}
	testMantisHubDispatchBackend(t, scenario, driver, postgresDSN)
}

func testMantisHubDispatchBackend(t *testing.T, scenario, driver, postgresDSN string) {
	t.Helper()
	testMantisHubDispatchOnExecution(t, scenario, driver, postgresDSN, nil)
}

func testMantisHubDispatchOnExecution(t *testing.T, scenario, driver, postgresDSN string, store *repo.Store) {
	t.Helper()
	managed := driver != "sqlite"

	late := scenario == "late-outcome" || scenario == "revoked-agent"
	loseReceipt := scenario == "lost-receipt" || late
	sameRequestRecovery := scenario == "gateway-receipt" || scenario == "timeout-receipt" || scenario == "empty-receipt"
	restartCancel := managed && scenario == "cancel"
	sealBeforeCreate := scenario == "seal-before-create"
	automatic := scenario == "automatic"
	notify := scenario == "review-notice"
	binary := os.Getenv("MANTIS_HUB_BIN")
	if binary == "" {
		t.Skip("build mantis-hub and set MANTIS_HUB_BIN for the two-module acceptance")
	}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	var platform *httptest.Server
	if store == nil {
		platform, store, _ = newDaemonTestServer(t)
	} else {
		platform, store, _ = newDaemonTestServerWithStore(t, store)
	}
	if err := store.PutUser(domain.User{LoginName: "mantis-acceptance"}); err != nil {
		t.Fatalf("create execution user: %v", err)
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
	case "late-outcome", "revoked-agent":
		wantTask = "doing"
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
	definition := domain.WorkflowDefinition{
		ID: workflow, Name: "Mantis acceptance", ProjectID: project, SandboxProfileID: "test-native",
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Name: "Run proof", Type: "script", ScriptLanguage: "shell", Script: script, MaxAttempts: 1},
		},
	}
	if err := store.PutWorkflow(definition); err != nil {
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

	verifySDK := !managed && scenario == "success" && os.Getenv("MANTIS_SDK_CONTRACT") == "1"
	verifyZYMI := !managed && scenario == "success" && os.Getenv("MANTIS_ZYMI_WORKSPACE_BIN") != ""
	timeout := 45 * time.Second
	if scenario == "web-review" {
		timeout = 4 * time.Minute
	}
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
	var allowRecoveryLookup atomic.Bool
	var readinessChecks atomic.Int32
	var schedulerKey atomic.Pointer[string]
	var allowCancel atomic.Bool
	var allowCreation atomic.Bool
	if loseReceipt || sameRequestRecovery || automatic || restartCancel || sealBeforeCreate {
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
			if (loseReceipt || sameRequestRecovery || automatic) && r.Request.Method == http.MethodPost && r.Request.URL.Path == "/api/runs/dispatch" &&
				r.StatusCode == http.StatusCreated && discarded.CompareAndSwap(false, true) {
				if scenario == "empty-receipt" {
					if err := r.Body.Close(); err != nil {
						return err
					}
					r.Body = io.NopCloser(strings.NewReader("null"))
					r.ContentLength = 4
					r.Header.Set("Content-Length", "4")
					return nil
				}
				return errors.New("fixture discarded a committed run response")
			}
			return nil
		}
		proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
			if scenario == "timeout-receipt" {
				w.WriteHeader(http.StatusRequestTimeout)
				return
			}
			w.WriteHeader(http.StatusBadGateway)
		}
		var gatewayHandler http.Handler = proxy
		if automatic || loseReceipt || restartCancel || sealBeforeCreate {
			gatewayHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if sealBeforeCreate && !allowCreation.Load() && r.Method == http.MethodPost && r.URL.Path == "/api/runs/dispatch" {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if restartCancel && !allowCancel.Load() && r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel") {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if (loseReceipt || (automatic && managed)) && discarded.Load() && !allowRecoveryLookup.Load() && r.Method == http.MethodGet &&
					strings.HasPrefix(r.URL.Path, "/api/runs/by-dispatch-key/") {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				if automatic && r.Method == http.MethodGet && r.URL.Path == "/api/runners" {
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
	ownerKey := "mantis-runner-acceptance-hub-owner-key"
	env := append(os.Environ(), "MANTIS_TOKEN=", "MANTIS_LOOPFORGE_TOKEN=")
	if notify {
		env = append(env, "MANTIS_NOTIFICATION_PLATFORM_TOKEN="+platformToken)
	}
	var webAccount string
	if scenario == "web-review" {
		webAccount = setupWebReviewAccount(t, root)
		env = append(env, "MANTIS_CONSOLE_ACCOUNTS_FILE="+filepath.Join(root, "accounts.json"))
	}
	db := filepath.Join(root, "hub.sqlite")
	dbArgs := []string{"-db", db}
	if managed {
		dbArgs = []string{"-driver", driver}
		seed := sha256.Sum256([]byte(root))
		ownerKey = "mantis-runner-test-owner-" + hex.EncodeToString(seed[:])
		env = append(env, "MANTIS_TENANT_ID=runner-"+hex.EncodeToString(seed[:8]))
		if driver == "postgres" {
			env = append(env, "MANTIS_POSTGRES_DSN="+postgresDSN)
		}
	}
	env = append(env, "MANTIS_OWNER_TOKEN="+ownerKey)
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
	runHub("", append([]string{"init"}, dbArgs...)...)
	starts := 0
	startHub := func() (string, func()) {
		t.Helper()
		starts++
		args := append([]string{"serve", "-listen", "127.0.0.1:0", "-print-address", "-parent-stdin"}, dbArgs...)
		if scenario == "web-review" {
			args = append(args, "-web-dir", "../../mantis/web/dist", "-dispatch-interval", "1s")
		}
		if managed {
			interval := "1h"
			if starts > 1 || automatic {
				interval = "200ms"
			}
			args = append(args, "-dispatch-interval", interval)
		}
		if late && !managed {
			args = append(args, "-lease", "3s")
		}
		hub := exec.CommandContext(ctx, binary, args...)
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
	wantImported := 1
	if notify {
		content += "- [ ] 1.2 Leave the independent task pending\n"
		wantImported = 2
	}
	if err := os.WriteFile(checklist, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	var imported []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(runHub("", "import", "-url", hubURL, "-project", "demo", "-change", "runner", "-file", checklist), &imported); err != nil || len(imported) != wantImported {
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
	bindingArgs := []string{"dispatch-bind", "-url", hubURL, "-project", "demo", "-loopforge-url", platformURL,
		"-loopforge-project", project, "-workflow", workflow, "-runner", machine.ID, "-request-id", "real-runner-binding"}
	originalBinding := runHub("", bindingArgs...)
	if err := json.Unmarshal(originalBinding, &binding); err != nil || binding.ID == "" {
		t.Fatalf("unexpected Runner binding: %+v (%v)", binding, err)
	}
	if scenario == "web-review" {
		if os.Getenv("MANTIS_DESKTOP_WORKBENCH") == "1" {
			secondProject := domain.Project{ID: "second-execution", Key: "second-execution", Name: "Second execution", OwnerID: user.ID}
			if err := store.PutProject(secondProject); err != nil {
				t.Fatal(err)
			}
			secondWorkflow := definition
			secondWorkflow.ID, secondWorkflow.ProjectID = "second-workflow", secondProject.ID
			if err := store.PutWorkflow(secondWorkflow); err != nil {
				t.Fatal(err)
			}
			runHub("", "project", "-url", hubURL, "-project", "second")
			runHub("", "dispatch-bind", "-url", hubURL, "-project", "second", "-loopforge-url", platformURL,
				"-loopforge-project", secondProject.ID, "-workflow", secondWorkflow.ID, "-runner", machine.ID)
		}
		verifyPlatformWebReview(t, ctx, store, definition, platform.URL, hubURL, binary, webAccount, agent.Token, ownerKey, imported[0].ID, user, platformToken)
		runHub("", "sync", "-url", hubURL, "-project", "demo", "-change", "runner", "-file", checklist)
		written, err := os.ReadFile(checklist)
		if err != nil || string(written) != strings.Replace(content, "[ ]", "[x]", 1) {
			t.Fatalf("approved task was not written back to tasks.md: %q (%v)", written, err)
		}
		t.Log("Hub review synced the original tasks.md")
		return
	}
	if replay := runHub("", bindingArgs...); string(replay) != string(originalBinding) {
		t.Fatalf("CLI changed the original Runner binding receipt: %s", replay)
	}
	policyArgs := []string{"dispatch-auto", "-url", hubURL, "-project", "demo", "-action", "disable", "-request-id", "real-runner-disabled-policy"}
	originalPolicy := runHub("", policyArgs...)
	var initialPolicy struct {
		Project string `json:"project"`
		Enabled bool   `json:"enabled"`
	}
	if err := json.Unmarshal(originalPolicy, &initialPolicy); err != nil || initialPolicy.Project != "demo" || initialPolicy.Enabled {
		t.Fatalf("unexpected initial policy: %+v (%v)", initialPolicy, err)
	}
	if replay := runHub("", policyArgs...); string(replay) != string(originalPolicy) {
		t.Fatalf("CLI changed the original disabled policy receipt: %s", replay)
	}
	var receipt struct {
		TaskID string `json:"task_id"`
		RunID  string `json:"run_id"`
		Status string `json:"status"`
		Key    string `json:"dispatch_key"`
		Cancel bool   `json:"cancel_requested"`
	}
	callHubStatus := func(want int, method, endpoint, token string, payload any, result any) {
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
		if res.StatusCode != want {
			var detail struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			}
			_ = json.NewDecoder(res.Body).Decode(&detail)
			_ = res.Body.Close()
			t.Fatalf("unexpected Hub response for %s: HTTP %d (want %d), %s %s", endpoint, res.StatusCode, want, detail.Code, detail.Message)
		}
		var decodeErr error
		if result != nil {
			decodeErr = json.NewDecoder(res.Body).Decode(result)
		}
		if err := res.Body.Close(); err != nil {
			t.Fatal(err)
		}
		if decodeErr != nil {
			t.Fatalf("decode Hub response for %s: %v", endpoint, decodeErr)
		}
	}
	callHub := func(method, endpoint, token string, payload any, result any) {
		callHubStatus(http.StatusOK, method, endpoint, token, payload, result)
	}
	input := map[string]string{"project": "demo", "change": "runner", "request_id": "physical-runner", "base_url": platformURL, "platform_project": project, "workflow_id": workflow}
	if managed {
		callHubStatus(http.StatusForbidden, http.MethodPost, "/dispatches/submit", ownerKey, input, nil)
		wrong := make(map[string]string, len(input))
		for key, value := range input {
			wrong[key] = value
		}
		wrong["base_url"] = "https://unconfigured.invalid"
		callHubStatus(http.StatusForbidden, http.MethodPost, "/dispatches/submit", agent.Token, wrong, nil)
		callHubStatus(http.StatusNotFound, http.MethodPost, "/dispatches/update", agent.Token, nil, nil)
	}
	submit := func() {
		t.Helper()
		callHub(http.MethodPost, "/dispatches/submit", agent.Token, input, &receipt)
		if receipt.Key == "" {
			t.Fatalf("dispatch receipt omitted its key: %+v", receipt)
		}
	}
	if sealBeforeCreate {
		submit()
		if receipt.Status != "unresolved" || receipt.RunID != "" {
			t.Fatalf("expected a reserved request without a platform run: %+v", receipt)
		}
		key := receipt.Key
		control := map[string]string{"project": "demo", "request_id": "physical-runner", "action": "inspect"}
		allowCreation.Store(true)
		callHub(http.MethodPost, "/dispatches/reconcile", ownerKey, control, &receipt)
		if receipt.Status != "unresolved" || receipt.Key != key || receipt.RunID != "" || createRequests.Load() != 0 {
			t.Fatalf("Owner inspection must not create an upstream run: %+v", receipt)
		}
		control["action"] = "cancel"
		callHub(http.MethodPost, "/dispatches/reconcile", ownerKey, control, &receipt)
		if receipt.Status != "cancelled" || receipt.Key != key || receipt.RunID != "" || !receipt.Cancel {
			t.Fatalf("expected the original dispatch key to settle without a run: %+v", receipt)
		}
		var task struct {
			Status string `json:"status"`
			Notes  []struct {
				Body string `json:"body"`
			} `json:"notes"`
		}
		callHub(http.MethodGet, "/projects/demo/tasks/"+receipt.TaskID, ownerKey, nil, &task)
		if task.Status != "blocked" || len(task.Notes) != 1 || !strings.Contains(task.Notes[0].Body, "sealed") {
			t.Fatalf("sealed dispatch did not block the original attempt with evidence: %+v", task)
		}
		control["action"] = "retry"
		callHub(http.MethodPost, "/dispatches/reconcile", ownerKey, control, &receipt)
		callHub(http.MethodGet, "/projects/demo/tasks/"+receipt.TaskID, ownerKey, nil, &task)
		runs, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: project}, "")
		if err != nil || len(runs) != 0 || task.Status != "todo" || createRequests.Load() != 0 {
			t.Fatalf("sealed key must requeue without any platform run: task=%+v runs=%d (%v)", task, len(runs), err)
		}
		return
	}
	var lostKey, committedID string
	if sameRequestRecovery {
		submit()
		if !discarded.Load() || (receipt.Status != "running" && receipt.Status != "succeeded") || receipt.RunID == "" || createRequests.Load() != 1 {
			t.Fatalf("expected a linked Runner run from the first request after %s: %+v, creates=%d", scenario, receipt, createRequests.Load())
		}
		lostKey, committedID = receipt.Key, receipt.RunID
		t.Logf("the first Hub submission recovered the committed Runner run %s after %s", committedID, scenario)
	}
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
		var task struct {
			LeaseUntil *time.Time `json:"lease_until"`
		}
		if late && !managed {
			callHub(http.MethodGet, "/projects/demo/tasks/"+receipt.TaskID, ownerKey, nil, &task)
			if task.LeaseUntil == nil {
				t.Fatal("expected current lease before simulating the interruption")
			}
		}
		if scenario == "revoked-agent" {
			callHub(http.MethodDelete, "/agents/"+agent.ID, ownerKey, nil, nil)
			callHubStatus(http.StatusUnauthorized, http.MethodPost, "/dispatches/submit", agent.Token, input, nil)
		}
		stopHub()
		if late {
			if !managed {
				waitFor(t, 8*time.Second, "Hub task lease to expire", func() bool { return !time.Now().Before(*task.LeaseUntil) })
			}
		}
		allowRecoveryLookup.Store(true)
		hubURL, stopHub = startHub()
		if managed && !late {
			waitFor(t, 10*time.Second, "restarted team Hub to apply the result without a client dispatch retry", func() bool {
				var received struct {
					Status string `json:"status"`
				}
				callHub(http.MethodGet, "/projects/demo/tasks/"+receipt.TaskID, ownerKey, nil, &received)
				return received.Status == "review"
			})
		}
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
		var stopContender func()
		if managed {
			_, stopContender = startHub()
			callHubStatus(http.StatusForbidden, http.MethodPost, "/dispatches/auto-policy", agent.Token, map[string]any{"project": "demo", "enabled": false}, nil)
		}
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
		if stopContender != nil {
			stopContender()
			allowRecoveryLookup.Store(true)
		}
		hubURL, stopHub = startHub()
		waitFor(t, 8*time.Second, "automatic reconciliation after Hub restart", func() bool { checkTask(); return task.Status == "review" })
		receipt.Status, receipt.TaskID, receipt.RunID, receipt.Key = "succeeded", imported[0].ID, before[0].ID, *key
		callHub(http.MethodGet, "/projects/demo/tasks/"+next[0].ID, ownerKey, nil, &task)
		if task.Status != "todo" || task.Attempt != 0 || createRequests.Load() != 1 {
			t.Fatalf("disabled scheduling started another task or duplicated a request: %+v, starts=%d", task, createRequests.Load())
		}
		if managed {
			var view struct {
				Dispatch struct {
					Automatic bool   `json:"automatic"`
					RunID     string `json:"run_id"`
					CanResume bool   `json:"can_resume"`
				} `json:"dispatch"`
			}
			callHub(http.MethodGet, "/projects/demo/tasks/"+receipt.TaskID+"/dispatch", agent.Token, nil, &view)
			if !view.Dispatch.Automatic || view.Dispatch.RunID != receipt.RunID || view.Dispatch.CanResume {
				t.Fatalf("the recovered run lost its automatic dispatch identity: %+v", view.Dispatch)
			}
		}
	} else if late {
		var view struct {
			Dispatch struct {
				RunID          string `json:"run_id"`
				Status         string `json:"status"`
				ReleasePending bool   `json:"release_pending"`
			} `json:"dispatch"`
		}
		waitFor(t, 10*time.Second, "outbox to observe the late physical Runner result", func() bool {
			callHub(http.MethodGet, "/projects/demo/tasks/"+imported[0].ID+"/dispatch", ownerKey, nil, &view)
			return view.Dispatch.Status == "succeeded"
		})
		if !view.Dispatch.ReleasePending {
			t.Fatal("a late result released the task occupancy without Owner confirmation")
		}
		receipt.Status, receipt.RunID = view.Dispatch.Status, view.Dispatch.RunID
	} else if wantRun == "succeeded" {
		firstArgs := args
		var failedReply atomic.Bool
		if notify {
			target, err := url.Parse(hubURL)
			if err != nil {
				t.Fatal(err)
			}
			proxy := httputil.NewSingleHostReverseProxy(target)
			proxy.ModifyResponse = func(response *http.Response) error {
				if response.StatusCode == http.StatusOK && failedReply.CompareAndSwap(false, true) {
					return errors.New("discard the first committed Hub dispatch response")
				}
				return nil
			}
			proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
			gateway := httptest.NewServer(proxy)
			t.Cleanup(gateway.Close)
			firstArgs = append([]string(nil), args...)
			firstArgs[2] = gateway.URL
		}
		first := runHub(agent.Token, firstArgs...)
		if notify {
			if !failedReply.Load() {
				t.Fatal("the first Hub acknowledgment was not discarded")
			}
			t.Log("the CLI recovered the original dispatch after its committed response was replaced by HTTP 502")
		}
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
		if restartCancel {
			var claimed struct {
				Version         int64 `json:"version"`
				LeaseGeneration int64 `json:"lease_generation"`
			}
			callHub(http.MethodGet, "/projects/demo/tasks/"+receipt.TaskID, ownerKey, nil, &claimed)
			var rejected struct {
				Code string `json:"code"`
			}
			callHubStatus(http.StatusConflict, http.MethodPost, "/tasks/release", ownerKey, map[string]any{
				"project": "demo", "task_id": receipt.TaskID, "expected_version": claimed.Version, "lease_generation": claimed.LeaseGeneration,
				"request_id": "release-active-runner", "reason": "Verify Runner occupancy",
			}, &rejected)
			if rejected.Code != "NOT_CLAIMABLE" {
				t.Fatalf("release of Runner-owned task returned %+v", rejected)
			}
		}
		requestControl := func(action string) {
			out := runHub("", "dispatch-reconcile", "-url", hubURL, "-project", "demo", "-request-id", "physical-runner", "-action", action)
			if err := json.Unmarshal(out, &receipt); err != nil {
				t.Fatalf("control response: %s (%v)", out, err)
			}
		}
		const cancelRequestID = "cancel-physical-runner"
		cancelArgs := func() []string {
			return []string{"dispatch-reconcile", "-url", hubURL, "-project", "demo", "-request-id", "physical-runner",
				"-action", "cancel", "-control-request-id", cancelRequestID}
		}
		firstCancel := runRunnerControlWithIncompleteReply(t, hubURL, runHub, "cancel", cancelRequestID)
		if err := json.Unmarshal(firstCancel, &receipt); err != nil {
			t.Fatalf("cancellation receipt: %s (%v)", firstCancel, err)
		}
		if receipt.Status != "running" || !receipt.Cancel {
			t.Fatalf("initial cancellation response must remain pending until Runner stops: %+v", receipt)
		}
		if restartCancel {
			payload := func(action string) map[string]string {
				return map[string]string{"project": "demo", "request_id": "physical-runner", "action": action}
			}
			forbidden := payload("cancel")
			forbidden["control_request_id"] = cancelRequestID
			callHubStatus(http.StatusForbidden, http.MethodPost, "/dispatches/reconcile", agent.Token, forbidden, nil)
			callHubStatus(http.StatusConflict, http.MethodPost, "/dispatches/reconcile", ownerKey, payload("retry"), nil)
			stopHub()
			allowCancel.Store(true)
			hubURL, stopHub = startHub()
			waitFor(t, 10*time.Second, "restarted Hub to finish the pending cancellation without another control request", func() bool {
				var task struct {
					Status string `json:"status"`
				}
				callHub(http.MethodGet, "/projects/demo/tasks/"+receipt.TaskID, ownerKey, nil, &task)
				return task.Status == "blocked"
			})
		}
		waitFor(t, 10*time.Second, "Runner cancellation confirmation", func() bool {
			requestControl("inspect")
			return receipt.Status == "cancelled"
		})
		if replay := runHub("", cancelArgs()...); string(replay) != string(firstCancel) {
			t.Fatalf("cancellation request did not replay its accepted intent after settlement: %s", replay)
		}
		t.Log("the Hub replayed the original cancellation intent after the real Runner stopped")
	} else {
		waitFor(t, 10*time.Second, "Runner failure recorded by Hub", func() bool {
			submit()
			return receipt.Status == "failed"
		})
	}
	if receipt.TaskID != imported[0].ID || receipt.Status != wantRun || receipt.RunID == "" {
		t.Fatalf("unexpected receipt: %+v, expected %s", receipt, wantRun)
	}
	if (loseReceipt || sameRequestRecovery) && (receipt.Key != lostKey || receipt.RunID != committedID || createRequests.Load() != 1) {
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
		ID      string `json:"id"`
		Status  string `json:"status"`
		Version int64  `json:"version"`
		Notes   []struct {
			Body string `json:"body"`
			Kind string `json:"kind"`
		} `json:"notes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil || resp.StatusCode != http.StatusOK || result.ID != receipt.TaskID ||
		result.Status != wantTask || len(result.Notes) != 1 || (wantTask == "review" && !strings.Contains(result.Notes[0].Body, marker)) ||
		!strings.Contains(result.Notes[0].Body, receipt.RunID) {
		t.Fatalf("original task did not receive the Runner evidence in %s: %+v, %v", wantTask, result, err)
	}
	if late && (result.Notes[0].Kind != "runner_result_stale" || !strings.Contains(result.Notes[0].Body, marker)) {
		t.Fatalf("expired task did not preserve the actual Runner result as late evidence: %+v", result.Notes[0])
	}
	if managed {
		var list []struct {
			TaskID     string `json:"task_id"`
			RunID      string `json:"run_id"`
			Status     string `json:"status"`
			WorkflowID string `json:"workflow_id"`
		}
		callHub(http.MethodGet, "/projects/demo/dispatches", ownerKey, nil, &list)
		if len(list) != 1 || list[0].TaskID != result.ID || list[0].RunID != receipt.RunID ||
			list[0].Status != wantRun || list[0].WorkflowID != workflow {
			t.Fatalf("project execution list lost the actual run: %+v", list)
		}
	}
	if managed && result.Status == "blocked" {
		var rejected struct {
			Code string `json:"code"`
		}
		callHubStatus(http.StatusConflict, http.MethodPost, "/tasks/update", ownerKey, map[string]any{
			"project": "demo", "task_id": result.ID, "expected_version": result.Version,
			"status": "todo", "request_id": "bypass-runner-control",
		}, &rejected)
		if rejected.Code != "NOT_CLAIMABLE" {
			t.Fatalf("manual task edit bypassed Runner control: %+v", rejected)
		}
	}
	waitForRunnerCleanup := func() {
		t.Helper()
		waitFor(t, 10*time.Second, "Runner to acknowledge workspace cleanup for the settled run", func() bool {
			cleanup, found := store.RunnerTask("rt-cleanup-" + receipt.RunID)
			return found && cleanup.Action == domain.RunnerTaskActionCleanupRun && cleanup.Status == domain.RunnerTaskSuccess
		})
	}
	if managed && late {
		control := map[string]string{"project": "demo", "request_id": "physical-runner", "action": "release"}
		var released struct {
			ReleasePending bool `json:"release_pending"`
		}
		allowRecoveryLookup.Store(false)
		callHubStatus(http.StatusConflict, http.MethodPost, "/dispatches/reconcile", ownerKey, control, nil)
		allowRecoveryLookup.Store(true)
		waitForRunnerCleanup()
		first := runRunnerControlWithIncompleteReply(t, hubURL, runHub, "release", "release-expired-runner")
		if err := json.Unmarshal(first, &released); err != nil || released.ReleasePending {
			t.Fatalf("keyed release did not clear Runner occupancy: %+v (%v)", released, err)
		}
		callHub(http.MethodPost, "/dispatches/reconcile", ownerKey, control, &released)
		var task struct {
			Status string `json:"status"`
		}
		callHub(http.MethodGet, "/projects/demo/tasks/"+receipt.TaskID, ownerKey, nil, &task)
		if released.ReleasePending || task.Status != "blocked" {
			t.Fatalf("Owner did not release the original attempt: dispatch=%+v task=%+v", released, task)
		}
		control["action"] = "retry"
		callHubStatus(http.StatusConflict, http.MethodPost, "/dispatches/reconcile", ownerKey, control, nil)
	}
	if restartCancel {
		waitForRunnerCleanup()
		retry := map[string]string{"project": "demo", "request_id": "physical-runner", "action": "retry"}
		keyedRetry := map[string]string{"project": "demo", "request_id": "physical-runner", "action": "retry", "control_request_id": "owner-resumes-stopped-run"}
		originalControl := runRunnerControlWithIncompleteReply(t, hubURL, runHub, "retry", keyedRetry["control_request_id"])
		callHub(http.MethodPost, "/dispatches/reconcile", ownerKey, retry, &receipt)
		revised, ok := store.Workflow(workflow)
		if !ok {
			t.Fatal("could not read the current workflow revision for the retry fixture")
		}
		revised.Nodes[0].Script = "printf '%s\\n' mantis-retry-terminal-output"
		if err := store.PutWorkflow(revised); err != nil {
			t.Fatal(err)
		}
		var next struct {
			Attempt int    `json:"attempt"`
			Status  string `json:"status"`
			Key     string `json:"dispatch_key"`
			RunID   string `json:"run_id"`
			TaskID  string `json:"task_id"`
		}
		input["request_id"] = "physical-runner-next"
		waitFor(t, 10*time.Second, "the next physical Runner attempt to succeed", func() bool {
			callHub(http.MethodPost, "/dispatches/submit", agent.Token, input, &next)
			return next.Status == "succeeded"
		})
		if next.Attempt != 2 || next.TaskID != receipt.TaskID || next.Key == "" || next.Key == receipt.Key || next.RunID == "" || next.RunID == receipt.RunID {
			t.Fatalf("confirmed cancellation did not let a new run advance on the same task: %+v", next)
		}
		callHubStatus(http.StatusConflict, http.MethodPost, "/dispatches/reconcile", ownerKey, retry, nil)
		firstHub := hubURL
		otherHub, stopOtherHub := startHub()
		hubURL = otherHub
		var recovered json.RawMessage
		callHub(http.MethodPost, "/dispatches/reconcile", ownerKey, keyedRetry, &recovered)
		if !bytes.Equal(bytes.TrimSpace(originalControl), bytes.TrimSpace(recovered)) {
			t.Fatal("another Hub did not replay the original retry after a second real Runner run")
		}
		keyedRetry["action"] = "release"
		callHubStatus(http.StatusConflict, http.MethodPost, "/dispatches/reconcile", ownerKey, keyedRetry, nil)
		stopOtherHub()
		hubURL = firstHub
		t.Log("a second Hub replayed the original settled retry after the next real Runner attempt succeeded")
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
			verifyMantisSDKContract(t, ctx, db, hubURL, ownerKey, runHub, target)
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
	if wantTask == "review" {
		var verifyNoticeReplay func()
		if notify {
			var auditor struct {
				Token string `json:"token"`
			}
			if err := json.Unmarshal(runHub("", "agent", "-url", hubURL, "-project", "demo", "-name", "Review notice auditor", "-scope", "read"), &auditor); err != nil || auditor.Token == "" {
				t.Fatalf("could not issue a read-only Hub credential: %v", err)
			}
			var page struct {
				Items []struct {
					Cursor int64  `json:"cursor"`
					TaskID string `json:"task_id"`
					Kind   string `json:"kind"`
					Status string `json:"status"`
				} `json:"items"`
			}
			callHub(http.MethodGet, "/projects/demo/events?after=0", auditor.Token, nil, &page)
			var cursor int64
			for _, event := range page.Items {
				if event.TaskID == receipt.TaskID && event.Kind == "task_handoff" && event.Status == "review" {
					if cursor != 0 {
						t.Fatal("the real Runner produced more than one review event")
					}
					cursor = event.Cursor
				}
			}
			if cursor <= 0 {
				t.Fatal("the real Runner did not produce an event for its original task entering review")
			}
			verifyNoticeReplay = verifyRunnerReviewNotice(t, ctx, store, runHub, user.ID, project, hubURL, platformURL,
				auditor.Token, cursor, receipt.TaskID, receipt.RunID, marker)
		}
		if !managed && !notify {
			runHub("", "review", "-url", hubURL, "-project", "demo", "-id", receipt.TaskID, "-verdict", "approve")
		} else {
			var reviewer struct {
				Token string `json:"token"`
			}
			callHub(http.MethodPost, "/reviewers", ownerKey, map[string]string{"project": "demo", "name": "Independent Reviewer"}, &reviewer)
			callHub(http.MethodPost, "/tasks/review", reviewer.Token, map[string]any{"project": "demo", "task_id": receipt.TaskID,
				"verdict": "approve", "expected_submission_revision": 1, "review_request_id": "independent-runner-review"}, &struct{}{})
		}
		var approved struct {
			Status string `json:"status"`
		}
		var view struct {
			Dispatch struct {
				RequestID string `json:"request_id"`
				RunID     string `json:"run_id"`
				Status    string `json:"status"`
				Evidence  string `json:"evidence"`
			} `json:"dispatch"`
		}
		path := "/projects/demo/tasks/" + receipt.TaskID
		callHub(http.MethodGet, path, ownerKey, nil, &approved)
		callHub(http.MethodGet, path+"/dispatch", ownerKey, nil, &view)
		if approved.Status != "done" || view.Dispatch.RequestID == "" || view.Dispatch.RunID != receipt.RunID ||
			view.Dispatch.Status != "succeeded" || !strings.Contains(view.Dispatch.Evidence, marker) {
			t.Fatalf("approval lost the original Runner association: task=%+v dispatch=%+v", approved, view.Dispatch)
		}
		if managed {
			var resumed, unauthorized struct {
				TaskID string `json:"task_id"`
				RunID  string `json:"run_id"`
				Key    string `json:"dispatch_key"`
			}
			resume := map[string]any{"project": "demo", "request_id": view.Dispatch.RequestID, "resume": true}
			if automatic {
				callHubStatus(http.StatusNotFound, http.MethodPost, "/dispatches/submit", agent.Token, resume, &unauthorized)
			} else {
				callHub(http.MethodPost, "/dispatches/submit", agent.Token, resume, &resumed)
				another := runHub("", "agent", "-url", hubURL, "-project", "demo", "-name", "Other worker")
				var other struct {
					Token string `json:"token"`
				}
				if err := json.Unmarshal(another, &other); err != nil || other.Token == "" {
					t.Fatalf("could not issue a different Worker credential: %v", err)
				}
				callHubStatus(http.StatusNotFound, http.MethodPost, "/dispatches/submit", other.Token, resume, &unauthorized)
				if resumed.TaskID != receipt.TaskID || resumed.RunID != receipt.RunID || resumed.Key != receipt.Key {
					t.Fatal("resume changed the original manual dispatch association")
				}
			}
			if unauthorized.Key != "" {
				t.Fatal("manual resume exposed a dispatch outside its authorized scope")
			}
		}
		if managed || notify {
			runHub("", "sync", "-url", hubURL, "-project", "demo", "-change", "runner", "-file", checklist)
			written, err := os.ReadFile(checklist)
			if err != nil || string(written) != strings.Replace(content, "[ ]", "[x]", 1) {
				t.Fatalf("approved Hub task was not written back to tasks.md: %q (%v)", written, err)
			}
		}
		if verifyNoticeReplay != nil {
			verifyNoticeReplay()
		}
		t.Logf("approval preserved original run %s and its evidence", receipt.RunID)
	}
	t.Logf("one terminal Runner task executed on %s; dispatch %s, run %s (%s) and Hub task %s (%s): %s", machine.Name, receipt.Key, receipt.RunID, wantRun, receipt.TaskID, wantTask, result.Notes[0].Body)
}
