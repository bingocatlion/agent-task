// SPDX-License-Identifier: GPL-3.0-only

package scylladb_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/httpapi"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
)

const recommissionRunnerFixtureEnv = "MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_"

func TestScyllaRecommissionFixtureHTTP(t *testing.T) {
	if os.Getenv(recommissionRunnerFixtureEnv+"RECOMMISSION_WORKLOAD") != "http-complete" {
		t.Skip("requires the disposable v28 fixture and its native Runner binary")
	}
	binary := os.Getenv(recommissionRunnerFixtureEnv + "RECOMMISSION_RUNNER_BINARY")
	token := os.Getenv(recommissionRunnerFixtureEnv + "RECOMMISSION_RUNNER_SESSION")
	if !filepath.IsAbs(binary) || !strings.HasPrefix(token, "afr_") || len(token) < 40 {
		t.Fatal("missing the isolated Runner binary or its session")
	}
	t.Setenv("AGENTFLOW_RUNNER_LONG_POLL_TIMEOUT", "1s")
	scylladb.DriveScyllaRecommissionFixtureHTTP(t, func(ctx context.Context, stores scylladb.MySQLScyllaRecommissionWorkerStores, run domain.Run, settled func()) {
		verifyRecommissionRunnerDaemon(t, ctx, stores, run, binary, token, settled)
	})
}

type recommissionObservedResponse struct {
	http.ResponseWriter
	status    int
	claimBody *bytes.Buffer
}

func (w *recommissionObservedResponse) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *recommissionObservedResponse) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	if w.claimBody != nil && w.status == http.StatusOK {
		_, _ = w.claimBody.Write(data)
	}
	return w.ResponseWriter.Write(data)
}

func recommissionClaimIdentity(ctx context.Context, body []byte, runID, runnerID string) (string, bool) {
	if len(body) == 0 && ctx.Err() != nil {
		// Gin can flush its default 200 when a canceled long poll returns.
		// Only the task-bearing response acknowledges an actual lease.
		return "", true
	}
	var reply struct {
		Task domain.RunnerTask `json:"task"`
	}
	valid := json.Unmarshal(body, &reply) == nil && reply.Task.ID != "" && reply.Task.RunID == runID &&
		reply.Task.RunnerID == runnerID && reply.Task.Attempt == 1
	return reply.Task.ID, valid
}

func TestRecommissionWorkloadHTTPClaimDistinguishesCanceledPoll(t *testing.T) {
	g := gin.New()
	g.POST("/runners/tasks/claim", func(c *gin.Context) { <-c.Request.Context().Done() })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/runners/tasks/claim", nil)
	w := &recommissionObservedResponse{ResponseWriter: httptest.NewRecorder(), claimBody: &bytes.Buffer{}}
	g.ServeHTTP(w, req)
	if w.status != http.StatusOK || w.claimBody.Len() != 0 {
		t.Fatalf("expected Gin's empty 200 response on canceled poll, got %d with %d bytes", w.status, w.claimBody.Len())
	}
	if id, valid := recommissionClaimIdentity(req.Context(), w.claimBody.Bytes(), "run", "runner"); !valid || id != "" {
		t.Fatal("a canceled long poll was counted as a lease or rejected as malformed")
	}
	if _, valid := recommissionClaimIdentity(t.Context(), nil, "run", "runner"); valid {
		t.Fatal("an unexpected live empty claim response was accepted")
	}
	for _, task := range []domain.RunnerTask{
		{ID: "script", RunID: "run", RunnerID: "runner", Attempt: 1},
		{ID: "other", RunID: "unapproved", RunnerID: "runner", Attempt: 1},
	} {
		payload, err := json.Marshal(map[string]any{"task": task})
		if err != nil {
			t.Fatal(err)
		}
		id, valid := recommissionClaimIdentity(t.Context(), payload, "run", "runner")
		if valid != (task.ID == "script") || valid && id != task.ID {
			t.Fatalf("unexpected claim classification for %q: %t", id, valid)
		}
	}
}

func verifyRecommissionRunnerDaemon(t *testing.T, ctx context.Context, stores scylladb.MySQLScyllaRecommissionWorkerStores,
	run domain.Run, binary, token string, settled func(),
) {
	t.Helper()
	runnerID := run.ExecutionContext.ExecutionRunnerID
	machine, ok := stores.Runners.RunnerSessionByHash(fmt.Sprintf("%x", sha256.Sum256([]byte(token))))
	if !ok || machine.ID != runnerID || machine.SessionExpiresAt == nil || time.Until(*machine.SessionExpiresAt) <= 5*time.Minute {
		t.Fatal("could not resume the archived Runner session")
	}
	root := t.TempDir()
	workspace := filepath.Join(root, "work")
	state, err := json.Marshal(map[string]any{"runnerId": runnerID, "sessionToken": token, "expiresAt": machine.SessionExpiresAt})
	statePath := filepath.Join(root, "state.json")
	if err != nil || os.WriteFile(statePath, state, 0o600) != nil {
		t.Fatal("could not create the private Runner state file")
	}
	var mu sync.Mutex
	posts := make(map[string]int)
	responses := make(map[string]int)
	claims := make(map[string]int)
	invalidClaims := 0
	ready := make(chan struct{})
	var firstHeartbeat sync.Once
	handler := httpapi.NewFixedRunnerLeaseHandler(stores.Runners, stores.Tasks)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		observed := &recommissionObservedResponse{ResponseWriter: w}
		if r.Method == http.MethodPost && r.URL.Path == "/runners/tasks/claim" {
			observed.claimBody = &bytes.Buffer{}
		}
		handler.ServeHTTP(observed, r)
		mu.Lock()
		responses[fmt.Sprintf("%s %s %d", r.Method, r.URL.Path, observed.status)]++
		if r.Method == http.MethodPost && observed.status == http.StatusOK {
			posts[r.URL.Path]++
			if observed.claimBody != nil {
				id, valid := recommissionClaimIdentity(r.Context(), observed.claimBody.Bytes(), run.ID, runnerID)
				if !valid {
					invalidClaims++
				} else if id != "" {
					claims[id]++
				}
			}
			if r.URL.Path == "/runners/heartbeat" {
				firstHeartbeat.Do(func() { close(ready) })
			}
		}
		mu.Unlock()
	}))
	defer server.Close()
	checkBadRunnerSession(t, ctx, server.URL)

	cmd := exec.CommandContext(ctx, binary, "-server="+server.URL, "-state="+statePath, "-workspace="+workspace,
		"-heartbeat=1s", "-long-poll=3s", "-concurrency=1", "-auto-update=false")
	cmd.Dir = root
	// Runner CLI requires a nonempty bootstrap setting even for a persisted
	// session. This fixture never registers a Runner or accepts this value.
	unacceptedBootstrap := rand.Text()
	cmd.Env = []string{"PATH=/usr/bin:/bin", "TMPDIR=" + root, "AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + unacceptedBootstrap}
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatalf("could not start the native Runner daemon: %v", err)
	}
	done := make(chan struct{})
	var exit error
	go func() {
		exit = cmd.Wait()
		close(done)
	}()
	defer func() {
		select {
		case <-done:
		default:
			_ = cmd.Process.Kill()
			<-done
		}
		log := output.String()
		if strings.Contains(log, token) || strings.Contains(log, unacceptedBootstrap) {
			t.Error("the Runner daemon logged a fixture session credential")
		}
		if t.Failed() {
			mu.Lock()
			t.Logf("Runner HTTP responses: %v", responses)
			mu.Unlock()
			t.Log(strings.NewReplacer(token, "[redacted]", unacceptedBootstrap, "[redacted]").Replace(log))
		}
	}()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	select {
	case <-ready:
	case <-done:
		t.Fatalf("Runner daemon exited before its first HTTP heartbeat: %v", exit)
	case <-deadline.C:
		t.Fatal("Runner daemon did not publish an HTTP heartbeat within 10 seconds")
	case <-ctx.Done():
		t.Fatal("isolated Runner fixture ended before its first HTTP heartbeat")
	}
	settled()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("could not stop the real Runner daemon: %v", err)
	}
	select {
	case <-done:
		if exit != nil || !strings.Contains(output.String(), "runner stopped") {
			t.Fatalf("Runner daemon did not drain cleanly: %v", exit)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("Runner daemon did not exit after SIGTERM")
	}
	if _, err := os.Stat(filepath.Join(workspace, "runs", run.ID)); !os.IsNotExist(err) {
		t.Fatal("Run workspace still exists after the Runner reported cleanup")
	}
	present, found := stores.Runners.Runner(runnerID)
	if !found || present.Status != domain.RunnerStatusOffline || present.SessionTokenHash != machine.SessionTokenHash ||
		present.SessionExpiresAt == nil || !present.SessionExpiresAt.After(*machine.SessionExpiresAt) {
		t.Fatal("Runner daemon did not renew and gracefully disconnect the original session")
	}
	mu.Lock()
	requests := maps.Clone(posts)
	claimed := maps.Clone(claims)
	badClaims := invalidClaims
	mu.Unlock()
	if badClaims != 0 {
		t.Fatalf("Runner received %d invalid or out-of-scope claim responses", badClaims)
	}
	verifyRecommissionRunnerTaskHTTP(t, stores, run, requests, claimed)
	fmt.Println("RECOMMISSION_RUNNER_HTTP verified archived Runner session, task claims, output, cleanup and disconnect")
}

func checkBadRunnerSession(t *testing.T, ctx context.Context, base string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/runners/tasks/claim", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer afr_invalid_fixture_runner")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Runner task route could not be reached: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("Runner task route accepted an invalid session: HTTP %d", res.StatusCode)
	}
}

func verifyRecommissionRunnerTaskHTTP(t *testing.T, stores scylladb.MySQLScyllaRecommissionWorkerStores, run domain.Run, posts, claims map[string]int) {
	t.Helper()
	if posts["/runners/heartbeat"] == 0 || posts["/runners/disconnect"] != 1 || len(claims) != 2 {
		t.Fatalf("missing Runner heartbeat, two successful task claims or graceful disconnect: %v", posts)
	}
	var script, cleanup domain.RunnerTask
	for _, entry := range stores.Tasks.RunnerTasks() {
		if entry.RunID != run.ID {
			continue
		}
		task, found := stores.Tasks.RunnerTask(entry.ID)
		if !found {
			t.Fatal("could not read the completed Runner task")
		}
		if task.Action == domain.RunnerTaskActionCleanupRun && cleanup.ID == "" {
			cleanup = task
		} else if task.Action == "" && script.ID == "" {
			script = task
		} else {
			t.Fatal("unexpected Runner task in the newly settled Run")
		}
	}
	for _, task := range []domain.RunnerTask{script, cleanup} {
		if task.ID == "" || task.Status != domain.RunnerTaskSuccess || task.ExitCode == nil || *task.ExitCode != 0 || task.Attempt != 1 {
			t.Fatal("missing successful native script or cleanup receipt")
		}
		path := "/runners/tasks/" + task.ID
		if claims[task.ID] != 1 || posts[path+"/start"] != 1 || posts[path+"/events"] == 0 || posts[path+"/complete"] != 1 {
			t.Fatalf("missing ordinary HTTP calls for the %q task: %v", task.Action, posts)
		}
		kind, result := "stdout", "recommission-ok"
		if task.Action == domain.RunnerTaskActionCleanupRun {
			kind, result = "system", "run sandbox and workspace removed"
		}
		if strings.TrimSpace(task.Result) != result || !slices.ContainsFunc(stores.Tasks.RunnerTaskEvents(task.ID), func(event domain.RunnerTaskEvent) bool {
			return event.Type == kind && strings.TrimSpace(event.Data) == result
		}) {
			t.Fatalf("missing the %q Runner diagnostic or persisted output", kind)
		}
	}
}
