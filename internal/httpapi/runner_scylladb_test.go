// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gin-gonic/gin"
	"github.com/gocql/gocql"
)

type scyllaRunnerHTTPFixture struct {
	ctx           context.Context
	writer        *gocql.Session
	keyspace      string
	server        *httptest.Server
	runners       *scylladb.RunnersRepo
	tasks         *scylladb.RunnerTasksRepo
	artifacts     *scylladb.ArtifactsRepo
	runs          *scylladb.RunsRepo
	projects      *scylladb.ProjectsRepo
	workflows     *scylladb.WorkflowsRepo
	sandboxes     *scylladb.SandboxRepo
	runnerAPI     *runnersHandlers
	ownerID       int64
	personalToken string
}

func scyllaNativeRunnerBinary(t *testing.T) string {
	t.Helper()
	binary := os.Getenv("MANTIS_RUNNER_BIN")
	if binary == "" {
		t.Skip("set MANTIS_RUNNER_BIN to the native Runner built for this acceptance")
	}
	return binary
}

func startScyllaNativeRunner(t *testing.T, f *scyllaRunnerHTTPFixture, binary string) (mongoFixtureProcess, string) {
	t.Helper()
	var bind struct{ Code string }
	scyllaRunnerRequest(t, f.ctx, &http.Client{Timeout: 8 * time.Second}, f.server.URL,
		http.MethodPost, "/api/runners/bind-codes", nil,
		map[string]string{"Authorization": "Bearer " + f.personalToken}, http.StatusOK, &bind)
	if bind.Code == "" {
		t.Fatal("Runner binding did not issue a one-time code")
	}
	return startBoundScyllaNativeRunner(t, f.ctx, binary, f.server.URL, bind.Code, f.runners, f.ownerID)
}

func startBoundScyllaNativeRunner(t *testing.T, ctx context.Context, binary, serverURL, bindingCode string,
	registry *scylladb.RunnersRepo, ownerID int64,
) (mongoFixtureProcess, string) {
	t.Helper()
	return startBoundScyllaNativeRunnerWithRuntime(t, ctx, binary, serverURL, bindingCode, registry, ownerID, nil)
}

func startBoundScyllaNativeRunnerWithRuntime(t *testing.T, ctx context.Context, binary, serverURL, bindingCode string,
	registry *scylladb.RunnersRepo, ownerID int64, configure func(bin string) []string,
) (mongoFixtureProcess, string) {
	t.Helper()
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	sandbox := "bwrap"
	if runtime.GOOS == "darwin" {
		sandbox = "sandbox-exec"
	}
	for _, name := range []string{"sh", sandbox} {
		path, err := exec.LookPath(name)
		if err != nil {
			t.Fatalf("terminal Runner fixture requires %s: %v", name, err)
		}
		if err := os.Symlink(path, filepath.Join(bin, name)); err != nil {
			t.Fatal(err)
		}
	}
	env := []string{"AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + bindingCode, "PATH=" + bin}
	if configure != nil {
		env = append(env, configure(bin)...)
	}
	statePath := filepath.Join(root, "runner.json")
	process := startMongoFixtureProcess(t, root, "scylla-native-runner", binary,
		executionBinaryTestEnv(env...),
		"-server", serverURL, "-name", "scylla-native-runner", "-state", statePath,
		"-workspace", filepath.Join(root, "workspace"), "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
	var runnerID string
	awaitMongoWorkbench(t, ctx, "native ScyllaDB Runner registration", func() bool {
		process.requireRunning(t)
		var state struct{ RunnerID string }
		data, err := os.ReadFile(statePath)
		if err != nil || json.Unmarshal(data, &state) != nil || state.RunnerID == "" {
			return false
		}
		runner, found := registry.Runner(state.RunnerID)
		if !found || runner.Status != domain.RunnerStatusOnline {
			return false
		}
		if runner.OwnerUserID != ownerID {
			t.Fatal("native Runner did not bind to the token's account")
		}
		runnerID = runner.ID
		return true
	})
	return process, runnerID
}

func TestScyllaExecutionNativeRunnerPersistsTerminalOutput(t *testing.T) {
	binary := scyllaNativeRunnerBinary(t)
	f := newScyllaRunnerHTTPFixture(t)
	process, runnerID := startScyllaNativeRunner(t, f, binary)
	const outputPath = "fixture-result.txt"
	const fromShell = "scylla-runner-terminal-stdout"
	const fileContent = "scylla-runner-file-from-real-shell"
	task := f.enqueueTerminal(t, runnerID, "native-output", "printf '%s\\n' '"+fromShell+"'; printf '%s' '"+fileContent+"' > "+outputPath, outputPath)
	var completed domain.RunnerTask
	awaitMongoWorkbench(t, f.ctx, "native terminal result in ScyllaDB", func() bool {
		process.requireRunning(t)
		var found bool
		completed, found = f.tasks.RunnerTask(task.ID)
		if found && (completed.Status == domain.RunnerTaskFailed || completed.Status == domain.RunnerTaskCanceled) {
			t.Fatalf("native Runner task ended before success: %s", completed.Error)
		}
		return found && completed.Status == domain.RunnerTaskSuccess
	})
	if completed.Attempt != 1 || completed.ExitCode == nil || *completed.ExitCode != 0 || completed.LeaseOwner != "" ||
		!strings.Contains(completed.Result, fromShell) || completed.Outputs == nil {
		t.Fatal("ScyllaDB did not retain the native Runner's original result receipt")
	}
	if !slices.ContainsFunc(f.tasks.RunnerTaskEvents(task.ID), func(event domain.RunnerTaskEvent) bool {
		return strings.Contains(event.Data, fromShell)
	}) {
		t.Fatal("native terminal events did not arrive in ScyllaDB")
	}
	blob := completed.Outputs.FileBlobs[outputPath]
	digest := sha256.Sum256([]byte(fileContent))
	if blob.ID != domain.RunnerOutputBlobID(task.ID, outputPath, completed.Attempt) || blob.Size != int64(len(fileContent)) ||
		blob.SHA256 != hex.EncodeToString(digest[:]) {
		t.Fatal("native Runner completion did not retain the uploaded artifact reference")
	}
	_, reader, err := f.artifacts.OpenArtifactBlob(f.ctx, task.RunID, blob.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if content, err := io.ReadAll(reader); err != nil || string(content) != fileContent {
		t.Fatalf("native Runner artifact bytes differ from the task output: %v", err)
	}
	process.stop()
	awaitMongoWorkbench(t, f.ctx, "native Runner disconnect", func() bool {
		runner, found := f.runners.Runner(runnerID)
		return found && runner.Status == domain.RunnerStatusOffline
	})
	t.Logf("ScyllaDB stored the native Runner event, artifact and receipt for %s", task.ID)
}

func TestScyllaExecutionNativeRunnerMaintenanceThroughFixedHTTP(t *testing.T) {
	binary := scyllaNativeRunnerBinary(t)
	f := newScyllaRunnerHTTPFixture(t)
	api := makeScyllaGateReworkAPI(t, f)
	client := &http.Client{Timeout: 5 * time.Second}
	headers := map[string]string{"Authorization": "Bearer " + f.personalToken}
	var bind struct{ Code string }
	scyllaRunnerRequest(t, f.ctx, client, api.URL, http.MethodPost, "/api/runners/bind-codes", nil, headers, http.StatusOK, &bind)
	process, id := startBoundScyllaNativeRunner(t, f.ctx, binary, api.URL, bind.Code, f.runners, f.ownerID)
	path := api.URL + "/api/runners/" + id + "/maintenance?provider=terminal&status=1"
	var maintenance domain.RunnerMaintenanceResult
	awaitMongoWorkbench(t, f.ctx, "maintenance status through the current control connection", func() bool {
		process.requireRunning(t)
		request, err := http.NewRequestWithContext(f.ctx, http.MethodGet, path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", headers["Authorization"])
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode == http.StatusServiceUnavailable {
			return false
		}
		if response.StatusCode != http.StatusOK {
			t.Fatalf("unexpected native Runner maintenance status HTTP %d", response.StatusCode)
		}
		if err := json.NewDecoder(response.Body).Decode(&maintenance); err != nil {
			t.Fatal(err)
		}
		return true
	})
	if maintenance.CanUpdate || maintenance.Status != "manual" {
		t.Fatalf("native Runner maintenance status should require a manual terminal update: %+v", maintenance)
	}
}

func TestScyllaExecutionNativeRunnerUsesFrozenSandboxAndCurrentCredential(t *testing.T) {
	binary := scyllaNativeRunnerBinary(t)
	t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x77}, 32)))
	f := newScyllaRunnerHTTPFixture(t)
	process, runnerID := startScyllaNativeRunner(t, f, binary)
	f.grantRunnerProject(t, runnerID)
	client := &http.Client{Timeout: 8 * time.Second}
	headers := map[string]string{"Authorization": "Bearer " + f.personalToken}
	request := func(method, path string, payload any, status int, result any) {
		t.Helper()
		scyllaRunnerRequest(t, f.ctx, client, f.server.URL, method, path, payload, headers, status, result)
	}
	const sandboxPath = "/api/sandboxes"
	const frozenValue = "frozen-v7-native-profile"
	profile := domain.SandboxProfile{ID: "scylla-frozen-native-profile", ProjectID: scyllaRunnerProjectID,
		Name: "Native workflow fixture", Driver: domain.SandboxDriverNative,
		Environment: map[string]string{"MANTIS_NATIVE_FIXTURE": frozenValue}}
	request(http.MethodPut, sandboxPath, profile, http.StatusOK, nil)
	frozen, found, err := f.sandboxes.LookupWorkflowSandbox(f.ctx, profile.ID)
	if err != nil || !found || frozen.Environment["MANTIS_NATIVE_FIXTURE"] != frozenValue {
		t.Fatalf("could not read saved sandbox from ScyllaDB: %v", err)
	}
	const credentialsPath = "/api/projects/" + scyllaRunnerProjectID + "/credentials"
	original := "fixture-initial-key"
	rotated := "fixture-runtime-only-rotated-credential"
	input := domain.ProjectCredentialInput{Name: "Native Runner fixture", Kind: domain.ProjectCredentialToken,
		Fields: []domain.ProjectCredentialVariableInput{{Name: "TEAM_RUNTIME_CREDENTIAL", Value: &original}}}
	var credential domain.ProjectCredential
	request(http.MethodPost, credentialsPath, input, http.StatusCreated, &credential)
	if credential.ID == "" {
		t.Fatal("credential route returned an empty ID")
	}
	definition, err := f.workflows.SaveWorkflow(domain.WorkflowDefinition{ID: "scylla-frozen-native-workflow",
		ProjectID: scyllaRunnerProjectID, Name: "Frozen native workflow", SandboxProfileID: profile.ID,
		ProjectCredentialIDs: []string{credential.ID}, Nodes: []domain.WorkflowNode{{ID: "shell", Type: "script"}}})
	if err != nil {
		t.Fatal(err)
	}
	definition, err = f.workflows.PublishWorkflow(definition.ID)
	if err != nil {
		t.Fatal(err)
	}
	definition.SandboxSnapshot = domain.RunnerSandbox(frozen)
	definition.SandboxSnapshot.Requirements = &domain.RunnerSandboxRequirements{}
	const outputPath = "sandbox-fixture-result.txt"
	command := "test \"$MANTIS_NATIVE_FIXTURE\" = '" + frozenValue + "' && test \"${#TEAM_RUNTIME_CREDENTIAL}\" -eq " +
		strconv.Itoa(len(rotated)) + " || exit 9\nprintf '%s\\n' \"$TEAM_RUNTIME_CREDENTIAL\" credential-delivered\n" +
		"printf '%s' \"$MANTIS_NATIVE_FIXTURE\" > " + outputPath
	task := f.prepareTerminal(t, runnerID, "native-credential", command, outputPath, definition, definition.SandboxSnapshot)
	profile.Environment["MANTIS_NATIVE_FIXTURE"] = "later-unfrozen-profile"
	request(http.MethodPut, sandboxPath, profile, http.StatusOK, nil)
	request(http.MethodDelete, sandboxPath+"?id="+profile.ID, nil, http.StatusConflict, nil)
	input.Fields[0].Value = &rotated
	request(http.MethodPut, credentialsPath+"/"+credential.ID, input, http.StatusOK, nil)
	if err := f.tasks.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	var completed domain.RunnerTask
	awaitMongoWorkbench(t, f.ctx, "native Runner executed the frozen sandbox and credential", func() bool {
		process.requireRunning(t)
		var found bool
		completed, found = f.tasks.RunnerTask(task.ID)
		if found && completed.Status == domain.RunnerTaskFailed {
			t.Fatalf("native Runner failed before credential acceptance: %s", completed.Error)
		}
		return found && completed.Status == domain.RunnerTaskSuccess
	})
	if completed.Outputs == nil || !strings.Contains(completed.Result, "credential-delivered") || !strings.Contains(completed.Result, "[redacted]") ||
		strings.Contains(completed.Result, rotated) || len(completed.ProjectCredentialEnv) != 0 ||
		!slices.Equal(completed.ProjectCredentialIDs, []string{credential.ID}) {
		t.Fatal("stored terminal result did not preserve credential scoping and redaction")
	}
	for _, event := range f.tasks.RunnerTaskEvents(task.ID) {
		if strings.Contains(event.Data, original) || strings.Contains(event.Data, rotated) {
			t.Fatal("credential content was visible in a stored Runner event")
		}
	}
	blob := completed.Outputs.FileBlobs[outputPath]
	_, reader, err := f.artifacts.OpenArtifactBlob(f.ctx, task.RunID, blob.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if data, err := io.ReadAll(reader); err != nil || string(data) != frozenValue {
		t.Fatalf("native sandbox read the current profile instead of the frozen one: %v", err)
	}
	blocked := f.prepareTerminal(t, runnerID, "disabled-credential", "printf should-not-run", outputPath, definition, definition.SandboxSnapshot)
	input.Disabled, input.Fields[0].Value = true, nil
	request(http.MethodPut, credentialsPath+"/"+credential.ID, input, http.StatusOK, nil)
	if err := f.tasks.PutRunnerTask(blocked); err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, f.ctx, "credential disabled before Runner delivery", func() bool {
		state, found := f.tasks.RunnerTask(blocked.ID)
		if found && state.Status == domain.RunnerTaskSuccess {
			t.Fatal("the Runner received a task whose credential was disabled")
		}
		if found && state.Status == domain.RunnerTaskFailed {
			if state.StartedAt != nil || strings.Contains(state.Result, "should-not-run") {
				t.Fatal("disabled credential reached local execution")
			}
			return true
		}
		return false
	})
}

func TestScyllaExecutionRunnerLongPollRechecksRotatedSession(t *testing.T) {
	t.Setenv("AGENTFLOW_RUNNER_DB_POLL_INTERVAL", "15s")
	f := newScyllaRunnerHTTPFixture(t)
	client := &http.Client{Timeout: 8 * time.Second}
	bootstrap := map[string]string{"Authorization": "Bearer " + f.personalToken}
	register := func(id string) (string, string) {
		t.Helper()
		var response struct{ RunnerID, SessionToken string }
		scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/register", map[string]any{
			"runnerId": id, "name": "scylla-long-poll-fixture", "os": "darwin", "arch": "arm64",
			"runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
		}, bootstrap, http.StatusOK, &response)
		return response.RunnerID, response.SessionToken
	}
	id, old := register("")
	if id == "" || old == "" {
		t.Fatal("initial Runner registration returned no session")
	}
	probe := &runnerWaitProbe{Store: f.runnerAPI.taskStore, waiting: make(chan struct{})}
	f.runnerAPI.taskStore = probe
	poll := []byte(`{"availableRuntimes":["terminal"],"supportsTaskAttempt":true}`)
	req, err := http.NewRequestWithContext(f.ctx, http.MethodPost, f.server.URL+"/runners/tasks/claim", bytes.NewReader(poll))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+old)
	req.Header.Set("Content-Type", "application/json")
	type pollResult struct {
		code int
		body []byte
		err  error
	}
	finished := make(chan pollResult, 1)
	go func() {
		response, err := client.Do(req)
		if err != nil {
			finished <- pollResult{err: err}
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		finished <- pollResult{code: response.StatusCode, body: body, err: err}
	}()
	select {
	case <-probe.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("the original session never waited on the real ScyllaDB queue")
	}
	registered, current := register(id)
	if registered != id || current == "" || old == current {
		t.Fatal("registration did not rotate the original Runner session")
	}
	queued := f.enqueueTerminal(t, id, "after-session-rotation", "printf next-task", "")
	f.runnerAPI.runnerWaiters.notify([]string{"terminal"})
	select {
	case result := <-finished:
		if result.err != nil || result.code != http.StatusUnauthorized || bytes.Contains(result.body, []byte(queued.ID)) {
			t.Fatalf("stale long poll did not reject the rotated session: status=%d err=%v", result.code, result.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("rotated long poll did not wake and reject the old session")
	}
	var claimed struct{ Task domain.RunnerTask }
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/tasks/claim",
		map[string]any{"availableRuntimes": []string{"terminal"}, "supportsTaskAttempt": true, "noWait": true},
		map[string]string{"Authorization": "Bearer " + current}, http.StatusOK, &claimed)
	if claimed.Task.ID != queued.ID || claimed.Task.Attempt != 1 {
		t.Fatal("the stale poll consumed the new task's first attempt")
	}
}

type runnerWaitProbe struct {
	runnertaskstore.Store
	probes  atomic.Int32
	waiting chan struct{}
}

func (p *runnerWaitProbe) ClaimRunnerTask(runner string, providers []string, now time.Time, ttl time.Duration, reclaim bool) (domain.RunnerTask, bool, error) {
	task, claimed, err := p.Store.ClaimRunnerTask(runner, providers, now, ttl, reclaim)
	if !claimed && err == nil && p.probes.Add(1) == 2 {
		close(p.waiting)
	}
	return task, claimed, err
}

type runnerClaimDeliveryProbe struct {
	runnertaskstore.Store
	runnertaskstore.UnissuedClaimReleaser
	first   atomic.Bool
	claimed chan domain.RunnerTask
	resume  chan struct{}
}

func (p *runnerClaimDeliveryProbe) ClaimRunnerTask(runner string, providers []string, now time.Time, ttl time.Duration, reclaim bool) (domain.RunnerTask, bool, error) {
	task, claimed, err := p.Store.ClaimRunnerTask(runner, providers, now, ttl, reclaim)
	if claimed && err == nil && p.first.CompareAndSwap(false, true) {
		p.claimed <- task
		<-p.resume
	}
	return task, claimed, err
}

func TestScyllaExecutionRunnerReleasesUnissuedClaimAfterSessionRotation(t *testing.T) {
	f := newScyllaRunnerHTTPFixture(t)
	client := &http.Client{Timeout: 10 * time.Second}
	bootstrap := map[string]string{"Authorization": "Bearer " + f.personalToken}
	register := func(id string) (string, string) {
		t.Helper()
		var response struct{ RunnerID, SessionToken string }
		scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/register", map[string]any{
			"runnerId": id, "name": "unissued-claim-fixture", "os": "darwin", "arch": "arm64",
			"runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
		}, bootstrap, http.StatusOK, &response)
		return response.RunnerID, response.SessionToken
	}
	id, originalToken := register("")
	f.grantRunnerProject(t, id)
	definition := domain.WorkflowDefinition{ID: "scylla-unissued-workflow", ProjectID: scyllaRunnerProjectID,
		Nodes: []domain.WorkflowNode{{ID: "shell", Type: "script"}}}
	task := f.prepareTerminal(t, id, "unissued-claim", "printf original", "", definition,
		&domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{Driver: domain.SandboxDriverNative}})
	task.MaxAttempts = 1
	if err := f.tasks.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	releaser, ok := f.runnerAPI.taskStore.(runnertaskstore.UnissuedClaimReleaser)
	if !ok {
		t.Fatal("selected ScyllaDB Runner store cannot release an unissued claim")
	}
	probe := &runnerClaimDeliveryProbe{Store: f.runnerAPI.taskStore, UnissuedClaimReleaser: releaser,
		claimed: make(chan domain.RunnerTask, 1), resume: make(chan struct{})}
	f.runnerAPI.taskStore = probe
	var releaseProbe sync.Once
	unblock := func() { releaseProbe.Do(func() { close(probe.resume) }) }
	t.Cleanup(unblock)
	oldRequest, err := http.NewRequestWithContext(f.ctx, http.MethodPost, f.server.URL+"/runners/tasks/claim",
		strings.NewReader(`{"availableRuntimes":["terminal"],"supportsTaskAttempt":true,"noWait":true}`))
	if err != nil {
		t.Fatal(err)
	}
	oldRequest.Header.Set("Authorization", "Bearer "+originalToken)
	oldRequest.Header.Set("Content-Type", "application/json")
	type claimResponse struct {
		status int
		body   []byte
		err    error
	}
	finished := make(chan claimResponse, 1)
	go func() {
		response, err := client.Do(oldRequest)
		if err != nil {
			finished <- claimResponse{err: err}
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		finished <- claimResponse{status: response.StatusCode, body: body, err: err}
	}()
	var first domain.RunnerTask
	select {
	case first = <-probe.claimed:
	case <-time.After(5 * time.Second):
		t.Fatal("old session did not obtain a real queue lease before delivery")
	}
	if first.ID != task.ID || first.Attempt != 1 || first.UnissuedClaimOperation == "" {
		t.Fatal("the real claim did not carry its exact internal write witness")
	}

	registered, currentToken := register(id)
	if registered != id || currentToken == "" || currentToken == originalToken {
		t.Fatal("registration did not rotate the original Runner session")
	}
	unblock()
	select {
	case result := <-finished:
		if result.err != nil || result.status != http.StatusUnauthorized || bytes.Contains(result.body, []byte(task.ID)) {
			t.Fatalf("rotated session received task data: status=%d err=%v", result.status, result.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("old claim did not reject the rotated session")
	}

	recovered, exists := f.tasks.RunnerTask(task.ID)
	if !exists || recovered.Status != domain.RunnerTaskQueued || recovered.Attempt != 0 || recovered.LeaseOwner != "" {
		t.Fatalf("unissued claim retained a lease after session rotation: found=%v status=%s attempt=%d", exists, recovered.Status, recovered.Attempt)
	}
	var claimed struct{ Task domain.RunnerTask }
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/tasks/claim",
		map[string]any{"availableRuntimes": []string{"terminal"}, "supportsTaskAttempt": true, "noWait": true},
		map[string]string{"Authorization": "Bearer " + currentToken}, http.StatusOK, &claimed)
	if claimed.Task.ID != task.ID || claimed.Task.Attempt != 1 || claimed.Task.UnissuedClaimOperation != "" {
		t.Fatal("new session did not receive the original task's only attempt")
	}
	if err := releaser.ReleaseUnissuedClaim(f.ctx, first); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("older claim witness was accepted against the new lease: %v", err)
	}
	if latest, ok := f.tasks.RunnerTask(task.ID); !ok || latest.Status != domain.RunnerTaskLeased || latest.LeaseOwner != id {
		t.Fatalf("replaying the old witness changed the new lease: found=%v status=%s", ok, latest.Status)
	}
}

func TestScyllaExecutionRunnerHTTPReclaimsAndRejectsOldSession(t *testing.T) {
	f := newScyllaRunnerHTTPFixture(t)
	client := &http.Client{Timeout: 8 * time.Second}
	bootstrap := map[string]string{"Authorization": "Bearer " + f.personalToken}
	request := func(method, path string, body any, headers map[string]string, status int, data any) {
		t.Helper()
		scyllaRunnerRequest(t, f.ctx, client, f.server.URL, method, path, body, headers, status, data)
	}
	register := func(id string) (string, string) {
		t.Helper()
		var response struct{ RunnerID, SessionToken string }
		request(http.MethodPost, "/runners/register", map[string]any{
			"runnerId": id, "name": "scylla-lease-fixture", "os": "darwin", "arch": "arm64",
			"runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
		}, bootstrap, http.StatusOK, &response)
		if response.RunnerID == "" || response.SessionToken == "" {
			t.Fatal("registration did not return a machine ID and credential")
		}
		return response.RunnerID, response.SessionToken
	}
	runnerID, oldToken := register("")
	task := f.enqueueTerminal(t, runnerID, "reclaimed", "printf 'reclaimed\\n'", "")
	first, claimed, err := f.tasks.ClaimRunnerTask(runnerID, []string{"terminal"}, time.Now().UTC(), 250*time.Millisecond, true)
	if err != nil || !claimed || first.ID != task.ID || first.Attempt != 1 {
		t.Fatalf("initial Runner lease not assigned: attempt %d, %v", first.Attempt, err)
	}
	awaitMongoWorkbench(t, f.ctx, "ScyllaDB Runner lease expiration", func() bool {
		_, err := f.tasks.ExpireRunnerTasks(time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}
		current, found := f.tasks.RunnerTaskControl(task.ID)
		return found && current.Status == domain.RunnerTaskQueued
	})
	newID, newToken := register(runnerID)
	if newID != runnerID || newToken == oldToken {
		t.Fatal("reconnecting with the same owner did not rotate the Runner session")
	}
	claim := map[string]any{"availableRuntimes": []string{"terminal"}, "noWait": true, "supportsTaskAttempt": true}
	request(http.MethodPost, "/runners/tasks/claim", claim, map[string]string{"Authorization": "Bearer " + oldToken}, http.StatusUnauthorized, nil)
	currentHeaders := map[string]string{"Authorization": "Bearer " + newToken}
	request(http.MethodPost, "/runners/heartbeat", map[string]any{"version": "fixture", "runtimes": []domain.RunnerRuntime{{Provider: "terminal"}}},
		currentHeaders, http.StatusOK, nil)
	var next struct{ Task domain.RunnerTask }
	request(http.MethodPost, "/runners/tasks/claim", claim, currentHeaders, http.StatusOK, &next)
	if next.Task.ID != task.ID || next.Task.Attempt != 2 {
		t.Fatal("Runner reconnect did not claim the original task under the next attempt")
	}
	path := "/runners/tasks/" + task.ID
	currentHeaders[domain.RunnerTaskAttemptHeader] = strconv.Itoa(first.Attempt)
	body := map[string]any{"status": domain.RunnerTaskSuccess, "result": "reclaimed", "exitCode": 0}
	request(http.MethodPost, path+"/complete", body, currentHeaders, http.StatusConflict, nil)
	currentHeaders[domain.RunnerTaskAttemptHeader] = strconv.Itoa(next.Task.Attempt)
	request(http.MethodPost, path+"/start", nil, currentHeaders, http.StatusOK, nil)
	event := map[string]any{"events": []domain.RunnerTaskEvent{{Seq: 1, Type: "stdout", Data: "reclaimed"}}}
	for _, want := range []int{1, 0} {
		var outcome struct{ Accepted int }
		request(http.MethodPost, path+"/events", event, currentHeaders, http.StatusOK, &outcome)
		if outcome.Accepted != want {
			t.Fatalf("retry accepted %d events, want %d", outcome.Accepted, want)
		}
	}
	request(http.MethodPost, path+"/complete", body, currentHeaders, http.StatusOK, nil)
	request(http.MethodPost, "/runners/deregister", nil, currentHeaders, http.StatusOK, nil)
	request(http.MethodPost, "/runners/tasks/claim", claim, currentHeaders, http.StatusUnauthorized, nil)
	if finished, found := f.tasks.RunnerTask(task.ID); !found || finished.Attempt != 2 || finished.Status != domain.RunnerTaskSuccess ||
		finished.Result != "reclaimed" {
		t.Fatal("reclaim and deregistration did not preserve the terminal receipt")
	}
}

func newScyllaRunnerHTTPFixture(t *testing.T) *scyllaRunnerHTTPFixture {
	t.Helper()
	return newScyllaRunnerHTTPFixtureWithin(t, scyllaHTTPFixtureTimeout)
}

func newScyllaRunnerHTTPFixtureWithin(t *testing.T, timeout time.Duration) *scyllaRunnerHTTPFixture {
	t.Helper()
	ctx, writer, reader, keyspace := newScyllaHTTPFixtureWithin(t, timeout)
	accounts, err := scylladb.OpenAccountsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	owner, _, err := accounts.RegisterLocalAccount("runner-fixture-owner", "native-runner-fixture-password",
		accountstore.SignupPolicy{AllowBootstrap: true})
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	readerAccounts, err := scylladb.OpenAccountsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	readerProjects, err := scylladb.OpenProjectsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := scylladb.OpenProjectCredentialsRepo(ctx, reader, keyspace, readerProjects, readerAccounts)
	if err != nil {
		t.Fatal(err)
	}
	sandboxes, err := scylladb.OpenSandboxRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	assets, err := scylladb.OpenAssetsRepo(ctx, reader, keyspace, sandboxes)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := scylladb.OpenWorkflowsRepo(ctx, reader, keyspace, workflowstore.Lookups{
		Sandbox: sandboxes.LookupWorkflowSandbox, CredentialBindings: credentials.ValidateWorkflowCredentialBindings,
		AgentScopes: assets.ValidateWorkflowAgentScopes,
	})
	if err != nil {
		t.Fatal(err)
	}
	apiSessions, err := scylladb.OpenRunnersRepo(ctx, reader, keyspace, readerAccounts, readerProjects)
	if err != nil {
		t.Fatal(err)
	}
	workerSessions, err := scylladb.OpenRunnersRepo(ctx, writer, keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	apiTasks, err := scylladb.OpenRunnerTasksRepo(ctx, reader, keyspace, apiSessions)
	if err != nil {
		t.Fatal(err)
	}
	workerTasks, err := scylladb.OpenRunnerTasksRepo(ctx, writer, keyspace, workerSessions)
	if err != nil {
		t.Fatal(err)
	}
	artifacts, err := scylladb.OpenArtifactsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := scylladb.OpenRunsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runsForAPI, err := scylladb.OpenRunsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := scylladb.OpenTokensRepo(ctx, reader, keyspace, readerAccounts)
	if err != nil {
		t.Fatal(err)
	}
	personalToken, err := newAPIToken()
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte(personalToken))
	token := domain.APIToken{ID: "runner-auth-fixture", UserID: owner.ID, TokenHash: hex.EncodeToString(hash[:]), Name: "Runner fixture"}
	if err := tokens.PutAPIToken(token); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", "")
	executor := engine.NewWithExecutionConfiguration(nil, nil, workflows, nil, engine.ExecutionConfiguration{
		Projects: readerProjects, Accounts: readerAccounts, ProjectCredentials: credentials,
	})
	d := &deps{fixedExecution: true, engine: executor, accountStore: readerAccounts, tokenStore: tokens,
		projectAccess: readerProjects, projectSettings: readerProjects, runnerStore: apiSessions, artifactStore: artifacts,
		runStateReader: runsForAPI, sandboxStore: sandboxes, credentialStore: credentials}
	runner := &runnersHandlers{deps: d, taskStore: apiTasks, runnerWaiters: newRunnerWaiterRegistry(),
		runnerControls: newRunnerControlHub(), runnerBindCodes: map[string]runnerBindCode{}}
	api := gin.New()
	api.Use((&tokenHandlers{deps: d}).userAccessAuth(), d.assetWriteGuard())
	api.POST("/api/runners/bind-codes", runner.issueRunnerBindCode)
	registerFixedSandboxRoutes(api, &catalogHandlers{deps: d, workflowStore: workflows})
	registerFixedProjectRoutes(api, &projectsHandlers{deps: d, store: readerProjects}, &projectCredentialsHandlers{deps: d})
	registerFixedRunnerMachineRoutes(api, runner, func(c *gin.Context) { c.Status(http.StatusOK) })
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	return &scyllaRunnerHTTPFixture{ctx: ctx, writer: writer, keyspace: keyspace, server: server, runners: workerSessions, tasks: workerTasks, artifacts: artifacts,
		runs: runs, projects: projects, workflows: workflows, sandboxes: sandboxes, runnerAPI: runner,
		ownerID: owner.ID, personalToken: personalToken}
}

const scyllaRunnerProjectID = "scylla-runner-project"

func (f *scyllaRunnerHTTPFixture) grantRunnerProject(t *testing.T, runnerID string) {
	t.Helper()
	if err := f.projects.PutProject(domain.Project{ID: scyllaRunnerProjectID, Name: "Scylla Runner project", OwnerID: f.ownerID}); err != nil {
		t.Fatal(err)
	}
	if err := f.runners.SetRunnerSharedProjects(runnerID, f.ownerID, []string{scyllaRunnerProjectID}); err != nil {
		t.Fatal(err)
	}
}

func (f *scyllaRunnerHTTPFixture) enqueueTerminal(t *testing.T, runnerID, suffix, command, output string) domain.RunnerTask {
	t.Helper()
	f.grantRunnerProject(t, runnerID)
	definition := domain.WorkflowDefinition{ID: "scylla-runner-workflow", ProjectID: scyllaRunnerProjectID,
		Nodes: []domain.WorkflowNode{{ID: "shell", Type: "script"}}}
	task := f.prepareTerminal(t, runnerID, suffix, command, output, definition,
		&domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{Driver: domain.SandboxDriverNative}})
	if err := f.tasks.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	return task
}

func (f *scyllaRunnerHTTPFixture) prepareTerminal(t *testing.T, runnerID, suffix, command, output string,
	definition domain.WorkflowDefinition, sandbox *domain.RunnerSandboxSpec,
) domain.RunnerTask {
	t.Helper()
	node := domain.WorkflowNode{ID: "shell", Type: "script"}
	run := domain.Run{WorkflowID: definition.ID, WorkflowSnapshot: definition, Status: "running",
		ExecutionContext: domain.TelemetryContext{ProjectID: definition.ProjectID, ResponsibleUserID: f.ownerID, ExecutionPinned: true,
			ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runnerID},
		Nodes: map[string]*domain.NodeRun{node.ID: {NodeID: node.ID, Status: "pending"}},
	}
	run, created, err := f.runs.CreateDispatchedRunContext(f.ctx, run,
		runstore.Dispatch{ProjectID: definition.ProjectID, DispatchKey: suffix, Fingerprint: "fixture-" + suffix})
	if err != nil || !created {
		t.Fatalf("create ScyllaDB run receipt: %v", err)
	}
	task := domain.RunnerTask{ID: "scylla-runner-" + suffix, RunID: run.ID, NodeID: node.ID, RunnerID: runnerID,
		Provider: "terminal", Workspace: "fixture-" + suffix, Command: command, MaxAttempts: 3,
		Sandbox: sandbox, ProjectCredentialIDs: definition.ProjectCredentialIDs}
	if output != "" {
		task.Invocation = &domain.RunnerInvocation{RunID: run.ID, NodeID: node.ID, InvocationID: task.ID,
			ArtifactTransfer: true, ReportOutputs: true, OutputFiles: []string{output}}
	}
	return task
}

func scyllaRunnerRequest(t *testing.T, ctx context.Context, client *http.Client, base, method, path string,
	payload any, headers map[string]string, status int, result any,
) {
	t.Helper()
	var body io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != status {
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 2048))
		t.Fatalf("%s %s returned HTTP %d, want %d: %s", method, path, response.StatusCode, status, detail)
	}
	if result != nil {
		if err := json.NewDecoder(response.Body).Decode(result); err != nil {
			t.Fatal(err)
		}
	}
}
