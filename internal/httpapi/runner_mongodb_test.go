// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

func TestMongoRunnerTaskHTTPLeaseAndOutput(t *testing.T) {
	ctx, tasks, runs, projects, router := newMongoRunnerHTTPHandler(t)

	const bootstrap = "fixture-mongo-runner-bootstrap"
	t.Setenv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", bootstrap)
	register := func(name, previousID string) (string, string) {
		t.Helper()
		rec := requestWithHeaders(t, router, http.MethodPost, "/api/runners/register", map[string]any{
			"runnerId": previousID, "name": name, "os": "darwin", "arch": "arm64", "version": domain.RunnerVersionArtifactTransfer,
			"runtimes": []domain.RunnerRuntime{{Provider: "mock", Status: "online"}},
		}, map[string]string{"X-Bootstrap-Token": bootstrap})
		if rec.Code != http.StatusOK {
			t.Fatalf("register fixture runner status=%d, want 200", rec.Code)
		}
		var registration struct {
			RunnerID string `json:"runnerId"`
			Session  string `json:"sessionToken"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &registration); err != nil || registration.RunnerID == "" || registration.Session == "" {
			t.Fatal("registration did not return a runner identity and session")
		}
		return registration.RunnerID, registration.Session
	}
	runner, oldSession := register("mongo-fixture-owner", "")
	rotatedRunner, session := register("mongo-fixture-owner", runner)
	if rotatedRunner != runner || session == oldSession {
		t.Fatal("session rotation did not preserve the runner identity and change its credential")
	}
	otherRunner, otherSession := register("mongo-fixture-peer", "")
	if runner == otherRunner {
		t.Fatal("independent runner sessions have the same identity")
	}
	const runID = "runner-mongo-http-run"
	const taskID = "runner-mongo-http-task"
	const file = "out/report.txt"
	const responsibleUser = int64(41)
	if err := projects.PutProject(domain.Project{ID: "fixture", OwnerID: responsibleUser}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	_, created, err := runs.CreateDispatchedRun(ctx, domain.Run{
		ID: runID, WorkflowID: "fixture", Status: "running", CreatedAt: now,
		ExecutionContext: domain.TelemetryContext{
			ProjectID: "fixture", ResponsibleUserID: responsibleUser,
			ExecutionRunnerID: runner, ExecutionMode: "runner", ExecutionPinned: true,
		},
	}, runstore.Dispatch{ProjectID: "fixture", DispatchKey: "mongo-http", Fingerprint: "mongo-http-fixture"},
		executionmongo.FixedTargetSettings{PlatformRunnerIDs: []string{runner}})
	if err != nil || !created {
		t.Fatalf("create linked execution run: created=%v error=%v", created, err)
	}
	if err := tasks.PutRunnerTask(domain.RunnerTask{
		ID: taskID, RunID: runID, RunnerID: runner, NodeID: "build", Provider: "mock", Prompt: "Produce fixture report",
		Invocation: &domain.RunnerInvocation{RunID: runID, ArtifactTransfer: true, OutputFiles: []string{file}},
	}); err != nil {
		t.Fatal(err)
	}

	const claimPath = "/runners/tasks/claim"
	requestClaim := map[string]any{"availableRuntimes": []string{"mock"}, "noWait": true, "supportsTaskAttempt": true}
	expectStatus := func(rec *httptest.ResponseRecorder, want int) {
		t.Helper()
		if rec.Code != want {
			t.Fatalf("response status=%d, want %d: %s", rec.Code, want, rec.Body.String())
		}
	}
	expectStatus(requestWithHeaders(t, router, http.MethodPost, claimPath, requestClaim, nil), http.StatusUnauthorized)
	winnerHeaders := map[string]string{"Authorization": "Bearer " + session}
	otherHeaders := map[string]string{"Authorization": "Bearer " + otherSession}
	oldHeaders := map[string]string{"Authorization": "Bearer " + oldSession}
	expectStatus(requestWithHeaders(t, router, http.MethodPost, claimPath, requestClaim, oldHeaders), http.StatusUnauthorized)
	heartbeat := map[string]any{
		"version": domain.RunnerVersionArtifactTransfer, "nativeSandboxAvailable": true,
		"runtimes": []domain.RunnerRuntime{{Provider: "mock", Status: domain.RuntimeStatusOnline}},
	}
	expectStatus(requestWithHeaders(t, router, http.MethodPost, "/runners/heartbeat", heartbeat, winnerHeaders), http.StatusOK)
	if registered, ok := tasks.Runner(runner); !ok || registered.Status != domain.RunnerStatusOnline || !registered.NativeSandboxAvailable {
		t.Fatal("HTTP heartbeat did not update the registration in MongoDB")
	}
	rec := requestWithHeaders(t, router, http.MethodPost, claimPath, requestClaim, winnerHeaders)
	expectStatus(rec, http.StatusOK)
	var claimed struct {
		Task domain.RunnerTask `json:"task"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &claimed); err != nil {
		t.Fatal(err)
	}
	if claimed.Task.ID != taskID || claimed.Task.LeaseOwner != runner || claimed.Task.Attempt != 1 {
		t.Fatalf("HTTP claim did not return the MongoDB task: id=%q runner=%q attempt=%d", claimed.Task.ID, claimed.Task.LeaseOwner, claimed.Task.Attempt)
	}
	winnerHeaders[domain.RunnerTaskAttemptHeader] = strconv.Itoa(claimed.Task.Attempt)
	otherHeaders[domain.RunnerTaskAttemptHeader] = winnerHeaders[domain.RunnerTaskAttemptHeader]
	expectStatus(requestWithHeaders(t, router, http.MethodPost, claimPath, requestClaim, otherHeaders), http.StatusNoContent)

	taskPath := "/runners/tasks/" + taskID
	expectStatus(requestWithHeaders(t, router, http.MethodPost, taskPath+"/start", nil, otherHeaders), http.StatusConflict)
	expectStatus(requestWithHeaders(t, router, http.MethodPost, taskPath+"/start", nil, winnerHeaders), http.StatusOK)
	event := map[string]any{"events": []domain.RunnerTaskEvent{{Seq: 1, Type: "stdout", Data: "report generated"}}}
	for _, want := range []int{1, 0} {
		rec = requestWithHeaders(t, router, http.MethodPost, taskPath+"/events", event, winnerHeaders)
		expectStatus(rec, http.StatusOK)
		var reply struct {
			Accepted int `json:"accepted"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil || reply.Accepted != want {
			t.Fatalf("HTTP event retry accepted %d, want %d: %v", reply.Accepted, want, err)
		}
	}
	if events := tasks.RunnerTaskEvents(taskID); len(events) != 1 || events[0].Data != "report generated" {
		t.Fatalf("HTTP event did not persist once in MongoDB: events=%d", len(events))
	}

	payload := []byte("fixture output from the registered runner")
	upload := httptest.NewRequest(http.MethodPut, taskPath+"/output-file?path="+url.QueryEscape(file), bytes.NewReader(payload))
	for key, value := range winnerHeaders {
		upload.Header.Set(key, value)
	}
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, upload)
	expectStatus(rec, http.StatusOK)
	var blob domain.ArtifactBlob
	if err := json.Unmarshal(rec.Body.Bytes(), &blob); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	expectedBlob := domain.ArtifactBlob{
		ID: domain.RunnerOutputBlobID(taskID, file, claimed.Task.Attempt), Size: int64(len(payload)), SHA256: hex.EncodeToString(sum[:]),
	}
	if blob != expectedBlob {
		t.Fatalf("uploaded bytes did not produce the expected MongoDB blob: size=%d id=%q", blob.Size, blob.ID)
	}

	complete := func(ref domain.ArtifactBlob) *httptest.ResponseRecorder {
		return requestWithHeaders(t, router, http.MethodPost, taskPath+"/complete", map[string]any{
			"status": domain.RunnerTaskSuccess, "exitCode": 0, "result": "accepted",
			"outputs": domain.RunnerTaskOutputs{FileBlobs: map[string]domain.ArtifactBlob{file: ref}},
		}, winnerHeaders)
	}
	wrong := blob
	wrong.Size++
	expectStatus(complete(wrong), http.StatusBadRequest)
	if control, ok := tasks.RunnerTaskControl(taskID); !ok || control.Status != domain.RunnerTaskRunning {
		t.Fatal("invalid output metadata partially completed the task")
	}
	expectStatus(complete(blob), http.StatusOK)
	final, ok := tasks.RunnerTask(taskID)
	if !ok || final.Status != domain.RunnerTaskSuccess || final.Result != "accepted" || final.LeaseOwner != "" ||
		final.Outputs == nil || final.Outputs.FileBlobs[file] != blob {
		t.Fatal("HTTP completion did not preserve the verified blob reference in MongoDB")
	}
	_, body, err := runs.OpenArtifactBlob(ctx, runID, blob.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if content, err := io.ReadAll(body); err != nil || !bytes.Equal(content, payload) {
		t.Fatalf("persisted output did not match uploaded bytes: %d bytes error=%v", len(content), err)
	}
	expectStatus(requestWithHeaders(t, router, http.MethodPost, "/runners/deregister", nil, winnerHeaders), http.StatusOK)
	expectStatus(requestWithHeaders(t, router, http.MethodPost, claimPath, requestClaim, winnerHeaders), http.StatusUnauthorized)
	if _, ok := tasks.Runner(runner); ok {
		t.Fatal("HTTP deregistration left the MongoDB runner visible")
	}
	if saved, ok := tasks.RunnerTask(taskID); !ok || saved.Status != domain.RunnerTaskSuccess {
		t.Fatal("HTTP deregistration changed the completed task receipt")
	}
}

func newMongoRunnerHTTPHandler(t *testing.T) (context.Context, *executionmongo.RunnersRepo, *executionmongo.RunsRepo, *executionmongo.ProjectsRepo, *gin.Engine) {
	t.Helper()
	ctx, db := newHTTPMongoExecutionFixture(t)
	tasks, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	// Use production routing and middleware. Machine registration, task leases,
	// events and uploaded output share the MongoDB fixture.
	e := engine.NewWithExecutionRuntime(sql, nil, nil, nil, engine.ExecutionConfiguration{
		Projects: projects, Runners: tasks,
	}, engine.ExecutionRuntimeStores{Artifacts: runs})
	routerContext, stop := context.WithCancel(ctx)
	router, background := NewWithNotificationsAndBackground(routerContext, sql, e, nil, "", "", notification.New(sql), BackgroundOptions{})
	t.Cleanup(func() {
		stop()
		background.Stop()
	})
	return ctx, tasks, runs, projects, router
}

func newHTTPMongoExecutionFixture(t *testing.T, monitors ...*event.CommandMonitor) (context.Context, *mongo.Database) {
	t.Helper()
	ctx, db := newHTTPMongoExecutionDatabase(t, monitors...)
	if err := executionmongo.InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	return ctx, db
}

func newHTTPMongoExecutionDatabase(t *testing.T, monitors ...*event.CommandMonitor) (context.Context, *mongo.Database) {
	t.Helper()
	raw := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	if raw == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MONGODB_URI to a local test replica set")
	}
	uri, err := url.Parse(raw)
	if err != nil || uri.Scheme != "mongodb" || uri.User != nil || uri.Path != "" && uri.Path != "/" {
		t.Fatal("HTTP execution fixture requires a local MongoDB URI without a database or credentials")
	}
	for _, seed := range strings.Split(uri.Host, ",") {
		host, _, err := net.SplitHostPort(seed)
		if err != nil || host != "127.0.0.1" {
			t.Fatal("HTTP execution fixture accepts only explicit IPv4 loopback seeds")
		}
	}
	config := options.Client().ApplyURI(raw).SetServerSelectionTimeout(10 * time.Second)
	if len(monitors) != 0 {
		config.SetMonitor(monitors[0])
	}
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	db := client.Database("mantis_http_execution_fixture_" + bson.NewObjectID().Hex())
	t.Cleanup(func() {
		defer cancel()
		disconnect, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := client.Disconnect(disconnect); err != nil {
			t.Error("disconnect HTTP execution fixture:", err)
		}
		if err := dropHTTPMongoExecutionDatabase(raw, db.Name()); err != nil {
			t.Error("drop HTTP execution fixture:", err)
		} else {
			t.Log("HTTP execution fixture namespace verified absent")
		}
	})
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		t.Fatal("reach HTTP execution fixture:", err)
	}
	return ctx, db
}

func dropHTTPMongoExecutionDatabase(uri, name string) error {
	return dropHTTPMongoExecutionDatabaseWithTimeout(uri, name, 10*time.Second)
}

func dropHTTPMongoExecutionDatabaseWithTimeout(uri, name string, retryTimeout time.Duration) (cleanupErr error) {
	if !strings.HasPrefix(name, "mantis_http_execution_fixture_") {
		return errors.New("refusing to drop a database outside the HTTP execution fixture namespace")
	}
	// Use a fresh primary connection after the workload client and any
	// native processes have stopped. A timeout can hide a committed drop.
	var sent atomic.Int32
	client, err := mongo.Connect(options.Client().ApplyURI(uri).
		SetAppName("mantis-http-fixture-cleanup").SetReadPreference(readpref.Primary()).
		SetMonitor(&event.CommandMonitor{Started: func(_ context.Context, command *event.CommandStartedEvent) {
			if command.CommandName == "dropDatabase" && command.DatabaseName == name {
				sent.Add(1)
			}
		}}).
		SetServerSelectionTimeout(5 * time.Second))
	if err != nil {
		return err
	}
	defer func() {
		if cleanupErr != nil {
			cleanupErr = fmt.Errorf("%w; %s", cleanupErr, readHTTPMongoFixtureTransactions(client))
		}
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		cleanupErr = errors.Join(cleanupErr, client.Disconnect(ctx))
	}()

	cleanupStarted := time.Now()
	for attemptNumber := 1; attemptNumber <= 4; attemptNumber++ {
		timeout := retryTimeout
		if attemptNumber == 4 {
			// Expired transactions are aborted by a periodic server task.
			// A verified idle transaction can outlive the three short
			// drop attempts after the native Worker has already exited.
			window := httpMongoFixtureIdleTransactionWindow(client)
			if window == 0 {
				return err
			}
			timeout = max(retryTimeout, window-time.Since(cleanupStarted))
		}
		attempt, stop := context.WithTimeout(context.Background(), timeout)
		dropErr := client.Database(name).Drop(attempt)
		stop()
		probe, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		names, probeErr := client.ListDatabaseNames(probe, bson.M{"name": name})
		cancel()
		if probeErr == nil && len(names) == 0 {
			return nil
		}
		probeState := "present"
		if probeErr != nil {
			probeState = "unverified"
		}
		operationErr := errors.Join(dropErr, probeErr)
		if operationErr == nil {
			operationErr = errors.New("successful drop left the fixture namespace visible")
		}
		err = fmt.Errorf("attempt=%d commands_sent=%d namespace=%s: %w", attemptNumber, sent.Load(), probeState, operationErr)
		if dropErr != nil && !mongo.IsTimeout(dropErr) && !mongo.IsNetworkError(dropErr) {
			return err
		}
	}
	return err
}

type httpMongoFixtureTransactions struct {
	Open     int64 `bson:"currentOpen"`
	Active   int64 `bson:"currentActive"`
	Inactive int64 `bson:"currentInactive"`
}

func (s *httpMongoFixtureTransactions) String() string {
	if s == nil {
		return "mongo_transactions=unverified"
	}
	return fmt.Sprintf("mongo_transactions=open:%d,active:%d,inactive:%d", s.Open, s.Active, s.Inactive)
}

// Report only counters, without server or session details.
func readHTTPMongoFixtureTransactions(client *mongo.Client) *httpMongoFixtureTransactions {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	var snapshot struct {
		Transactions *httpMongoFixtureTransactions `bson:"transactions"`
	}
	if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&snapshot); err != nil {
		return nil
	}
	return snapshot.Transactions
}

func httpMongoFixtureIdleTransactionWindow(client *mongo.Client) time.Duration {
	if transactions := readHTTPMongoFixtureTransactions(client); transactions == nil || transactions.Inactive == 0 {
		return 0
	}
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	var parameters struct {
		LifetimeSeconds int64 `bson:"transactionLifetimeLimitSeconds"`
	}
	query := bson.D{{Key: "getParameter", Value: 1}, {Key: "transactionLifetimeLimitSeconds", Value: 1}}
	if err := client.Database("admin").RunCommand(ctx, query).Decode(&parameters); err != nil ||
		parameters.LifetimeSeconds <= 0 || parameters.LifetimeSeconds > 120 {
		return 0
	}
	lifetime := time.Duration(parameters.LifetimeSeconds) * time.Second
	return lifetime + min(lifetime/2, time.Minute) + 5*time.Second
}
