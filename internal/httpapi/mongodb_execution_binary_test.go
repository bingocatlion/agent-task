// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionBinaryAuditsThenRunsHubApproval(t *testing.T) {
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{})
}

func TestMongoExecutionBinarySeparateAPIAndWorker(t *testing.T) {
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{separateWorker: true})
}

func TestMongoExecutionBinaryChecksOutPrivateGitThenApprovesHub(t *testing.T) {
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{withGit: true})
}

func TestMongoExecutionBinarySeparateWorkerChecksOutPrivateGit(t *testing.T) {
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{separateWorker: true, withGit: true})
}

func TestMongoExecutionBinaryBrowserRejectsAndReworks(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") == "" {
		t.Skip("provide MANTIS_EXECUTION_PLAYWRIGHT for the native Runner browser rework fixture")
	}
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{separateWorker: true, rework: true})
}

type mongoExecutionBinaryScenario struct {
	separateWorker, withGit, rework, issueDispatch, issueClosure, reconcileIssueTask, issueDeletion bool
	issueCalendar, projectSchedule, projectSchedulePortal, projectScheduleTauri                     bool
}

func testMongoExecutionBinaryHubApproval(t *testing.T, scenario mongoExecutionBinaryScenario) {
	t.Helper()
	separateWorker, withGit := scenario.separateWorker, scenario.withGit
	executionBin, runnerBin, hubBin := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN"), os.Getenv("MANTIS_HUB_BIN")
	if executionBin == "" || runnerBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN and MANTIS_RUNNER_BIN")
	}
	if !scenario.issueDispatch && hubBin == "" {
		t.Skip("provide built MANTIS_HUB_BIN for the Hub scenarios")
	}
	ctx, db := newHTTPMongoExecutionDatabase(t)
	root := t.TempDir()
	uri := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	env := executionBinaryTestEnv("AGENTFLOW_SESSION_SECRET=mongo-fixed-binary-fixture-secret-for-sessions",
		"AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true", "AGENTFLOW_DRAIN_TIMEOUT=5s", "AGENTFLOW_SCHEDULER_ENABLED=false",
		"AGENTFLOW_CONTROL_TOKEN=fixture-interprocess-control-secret",
		"MANTIS_EXECUTION_MONGODB_DATABASE="+db.Name(), "MANTIS_EXECUTION_MONGODB_URI="+uri, "MANTIS_EXECUTION_MONGODB_MIGRATION_URI="+uri)
	var git privateExecutionGit
	if withGit {
		git = startPrivateExecutionGit(t, ctx, root)
		env = append(env, "AGENTFLOW_CREDENTIAL_KEYS=fixture:MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	}
	command := func(args ...string) ([]byte, error) {
		t.Helper()
		attempt, stop := context.WithTimeout(ctx, 8*time.Second)
		defer stop()
		cmd := exec.CommandContext(attempt, executionBin, args...)
		cmd.Env, cmd.Dir = env, root
		return cmd.CombinedOutput()
	}
	runtimeArgs := func(role string) []string {
		return []string{"-db-driver", "mongodb", "-role", role, "-addr", "127.0.0.1:0", "-workspaces", filepath.Join(root, "workspaces-"+role)}
	}
	assertRefused := func(reason string) {
		t.Helper()
		out, err := command(runtimeArgs("api")...)
		if err == nil || !strings.Contains(string(out), reason) || strings.Contains(string(out), "listening on ") {
			t.Fatalf("startup did not reject %q before listening: %v\n%s", reason, err, out)
		}
	}
	assertRefused("run -db-action init")
	if existing, err := db.ListCollectionNames(ctx, bson.D{}); err != nil || len(existing) != 0 {
		t.Fatalf("failed startup modified an uninitialized catalog: %v (%v)", existing, err)
	}
	result, err := command("-db-driver", "mongodb", "-db-action", "init")
	var audit executionstorage.Audit
	if err != nil || json.Unmarshal(result, &audit) != nil || audit.Version < 12 || audit.Version != audit.TargetVersion || len(audit.Pending) != 0 || len(audit.History) != audit.Version {
		t.Fatalf("could not initialize the execution catalog: %v\n%s", err, result)
	}
	ledger := db.Collection("execution_schema_history")
	filter := bson.M{"_id": audit.Version}
	setDigest := func(digest string) {
		t.Helper()
		if update, err := ledger.UpdateOne(ctx, filter, bson.M{"$set": bson.M{"sha256": digest}}); err != nil || update.MatchedCount != 1 {
			t.Fatalf("change test migration digest: %v", err)
		}
	}
	setDigest("invalid-fixture-digest")
	assertRefused("invalid migration metadata")
	setDigest(audit.History[audit.Version-1].SHA256)

	initialRole := "all"
	if separateWorker {
		initialRole = "api"
	}
	control := startMongoFixtureProcess(t, root, "execution-control", executionBin, env, runtimeArgs(initialRole)...)
	url := executionProcessURL(t, ctx, control)
	call := mongoExecutionHTTPCall(t, ctx)
	call(url, http.MethodGet, "/api/health", nil, nil, http.StatusOK, nil)
	var worker mongoFixtureProcess
	if separateWorker {
		worker = startMongoFixtureProcess(t, root, "execution-worker", executionBin, append(env, "AGENTFLOW_API_URL="+url), runtimeArgs("worker")...)
		var health struct{ Role string }
		call(executionProcessURL(t, ctx, worker), http.MethodGet, "/api/health", nil, nil, http.StatusOK, &health)
		if health.Role != "worker" {
			t.Fatalf("unexpected execution process health role %q", health.Role)
		}
	}
	call(url, http.MethodGet, "/api/runs", nil, nil, http.StatusUnauthorized, nil)
	const fixturePassword = "mongodb-execution-fixture-passphrase"
	ownerAccount := mongoSchedulePortalAccount{Login: "startup-owner", Password: fixturePassword}
	viewerAccount := mongoSchedulePortalAccount{Login: "startup-viewer", Password: fixturePassword}
	if scenario.projectSchedulePortal || scenario.projectScheduleTauri {
		ownerAccount.Password, viewerAccount.Password = rand.Text(), rand.Text()
	}
	register := func(login, password string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User struct{ ID int64 } }
		session := call(url, http.MethodPost, "/api/auth/register", map[string]string{"login": login, "password": password}, nil, http.StatusOK, &result)
		if result.User.ID <= 0 || session == nil {
			t.Fatal("registration did not issue a persistent identity and signed cookie")
		}
		return session, result.User.ID
	}
	owner, ownerID := register(ownerAccount.Login, ownerAccount.Password)
	reviewer, reviewerID := register("startup-reviewer", fixturePassword)
	viewer, viewerID := register(viewerAccount.Login, viewerAccount.Password)
	ownerAccount.ID, viewerAccount.ID = ownerID, viewerID
	const projectID, workflowID, sandboxID = "startup-project", "startup-flow", "startup-native"
	const workflowName, runnerName = "Startup flow", "startup-runner"
	project := domain.Project{ID: projectID, Name: "Startup project", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: reviewerID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}
	call(url, http.MethodPut, "/api/projects", project, owner, http.StatusOK, nil)
	const proof = executionBinaryProof
	proofNode := domain.WorkflowNode{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell",
		Script: "printf '%s\\n' '" + proof + "'", MaxAttempts: 1}
	if withGit {
		repository := domain.Repository{ID: "startup-code", ProjectID: projectID, Provider: domain.RepositoryProviderHTTPS,
			Name: "code", CloneURL: git.remote, DefaultBranch: privateExecutionGitBase}
		call(url, http.MethodPut, "/api/repositories", repository, reviewer, http.StatusForbidden, nil)
		call(url, http.MethodPut, "/api/repositories", repository, owner, http.StatusOK, nil)
		var visible domain.Repository
		call(url, http.MethodGet, "/api/repositories/"+repository.ID, nil, viewer, http.StatusOK, &visible)
		if visible.CloneURL != repository.CloneURL || visible.DefaultBranch != privateExecutionGitBase {
			t.Fatal("the repository endpoint did not read the saved project checkout options")
		}
		project.DefaultRepositoryID, project.Members = visible.ID, nil
		call(url, http.MethodPut, "/api/projects", project, owner, http.StatusOK, nil)

		policy := map[string]any{"host": git.authority, "platform": domain.GitPlatformOther, "addresses": []string{git.address}}
		call(url, http.MethodPost, "/api/platform/git-https-hosts", policy, reviewer, http.StatusForbidden, nil)
		call(url, http.MethodPost, "/api/platform/git-https-hosts", policy, owner, http.StatusCreated, nil)
		credentials := fmt.Sprintf("/api/users/%d/git-http-credentials", ownerID)
		credential := map[string]string{"host": git.authority, "platform": domain.GitPlatformOther,
			"name": "Checkout fixture", "username": privateExecutionGitUser, "token": git.token}
		call(url, http.MethodPut, credentials, credential, reviewer, http.StatusForbidden, nil)
		call(url, http.MethodPut, credentials, credential, owner, http.StatusOK, nil)
		var publicCredentials json.RawMessage
		call(url, http.MethodGet, credentials, nil, owner, http.StatusOK, &publicCredentials)
		if !bytes.Contains(publicCredentials, []byte(git.authority)) || bytes.Contains(publicCredentials, []byte(git.token)) {
			t.Fatal("the Git credential response did not preserve its public metadata or leaked its token")
		}
		proofNode.Script = `test -z "${AGENTFLOW_GIT_HTTP_PASSWORD-}" && git -C code rev-parse HEAD > checkout.txt && git -C code branch --show-current >> checkout.txt && cat code/proof.txt >> checkout.txt && cat checkout.txt`
		proofNode.ArtifactOutputs = []domain.ArtifactContract{{Name: "checkout-proof", Path: "checkout.txt", Required: true}}
	}
	gateNode := domain.WorkflowNode{ID: "gate", Name: "Review", Type: "approval"}
	if scenario.rework {
		gateNode.RejectTo, gateNode.MaxReworks = proofNode.ID, 1
		proofNode.Script += `
if test -f .mantis-rework-proof; then
  printf '%s\n' 'rework-original-workspace=yes'
else
  printf '%s\n' 'first attempt' > .mantis-rework-proof
  printf '%s\n' 'rework-original-workspace=seeded'
fi`
	}
	call(url, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Startup native sandbox", ProjectID: projectID, Driver: domain.SandboxDriverNative}, owner, http.StatusOK, nil)
	call(url, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflowID, Name: workflowName, ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{proofNode, gateNode},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}},
	}, owner, http.StatusOK, nil)
	if scenario.rework || scenario.issueDispatch {
		call(url, http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)
	}
	var binding struct{ Code string }
	call(url, http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
	if binding.Code == "" {
		t.Fatal("startup service did not issue the one-time Runner binding")
	}
	statePath := filepath.Join(root, "runner.json")
	runnerEnv := executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + binding.Code)
	if withGit {
		runnerEnv = append(runnerEnv, "GIT_SSL_CAINFO="+git.caPath)
	}
	runnerProcess := startMongoFixtureProcess(t, root, "runner", runnerBin, runnerEnv,
		"-server", url, "-name", runnerName, "-state", statePath, "-workspace", filepath.Join(root, "runner-work"),
		"-heartbeat", "1s", "-long-poll", "3s", "-auto-update=false")
	var runner struct{ RunnerID string }
	awaitMongoWorkbench(t, ctx, "binary Runner registration", func() bool {
		runnerProcess.requireRunning(t)
		state, err := os.ReadFile(statePath)
		return err == nil && json.Unmarshal(state, &runner) == nil && runner.RunnerID != ""
	})
	call(url, http.MethodPut, "/api/runners/"+runner.RunnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	if scenario.issueDispatch {
		const title = "Dispatch this scoped MongoDB requirement"
		var issue domain.Issue
		call(url, http.MethodPut, "/api/issues", domain.Issue{ProjectID: projectID, Title: title, Status: "todo",
			WorkflowID: workflowID, AssigneeUserID: ownerID}, reviewer, http.StatusOK, &issue)
		if issue.ID == "" || issue.Title != title || issue.WorkflowID != workflowID || issue.LatestTaskID != "" {
			t.Fatalf("the writer did not create an unstarted requirement with the assigned LOOP: %+v", issue)
		}
		api := startMongoFixtureProcess(t, root, "execution-browser-api", executionBin, env, runtimeArgs("api")...)
		apiURL := executionProcessURL(t, ctx, api)
		if scenario.issueCalendar || scenario.projectSchedule {
			args := runtimeArgs("worker")
			args[len(args)-1] = filepath.Join(root, "workspaces-calendar-peer")
			peer := startMongoFixtureProcess(t, root, "execution-calendar-worker-peer", executionBin,
				append(env, "AGENTFLOW_API_URL="+url), args...)
			var health struct{ Role string }
			call(executionProcessURL(t, ctx, peer), http.MethodGet, "/api/health", nil, nil, http.StatusOK, &health)
			if health.Role != "worker" {
				t.Fatalf("expected a second packaged calendar Worker, got %q", health.Role)
			}
			if scenario.projectSchedule {
				history := verifyMongoBinaryProjectSchedule(t, ctx, db, apiURL, url, issue, runner.RunnerID, reviewer, viewer)
				if scenario.projectSchedulePortal || scenario.projectScheduleTauri {
					verifyMongoBinaryProjectSchedulePortal(t, apiURL, url, viewer, mongoSchedulePortalFixture{
						ProjectID: projectID, WorkflowID: workflowID, WorkflowName: workflowName,
						RunnerID: runner.RunnerID, RunnerName: runnerName, Owner: ownerAccount, Viewer: viewerAccount,
						HistoryID: history.ID, HistoryName: history.Name,
					}, scenario.projectScheduleTauri)
				}
			} else {
				verifyMongoBinaryIssueCalendar(t, ctx, db, apiURL, url, issue, runner.RunnerID, reviewer, viewer)
			}
			worker.requireRunning(t)
			peer.requireRunning(t)
			return
		}
		if scenario.issueDeletion {
			verifyMongoBinaryIssueDeletion(t, ctx, db, apiURL, url, issue, runner.RunnerID, reviewer, viewer, reviewerID)
			return
		}
		completed := verifyMongoBinaryIssueDispatch(t, ctx, db, apiURL, url, issue, runner.RunnerID, reviewer, viewer, reviewerID)
		if scenario.issueClosure {
			verifyMongoBinaryIssueClosure(t, ctx, db, apiURL, url, issue, runner.RunnerID, completed, reviewer, viewer, reviewerID)
		}
		if scenario.reconcileIssueTask {
			startPeer := func(role string) mongoFixtureProcess {
				return startMongoFixtureProcess(t, root, "execution-history-"+role, executionBin,
					append(env, "AGENTFLOW_API_URL="+url), runtimeArgs(role)...)
			}
			verifyMongoBinaryIssueTaskRestart(t, ctx, db, apiURL, completed, reviewer, viewer, worker, startPeer)
		}
		return
	}
	var platformToken struct{ Token string }
	call(url, http.MethodPost, "/api/auth/tokens", map[string]string{"name": "Hub dispatch"}, owner, http.StatusCreated, &platformToken)
	if platformToken.Token == "" {
		t.Fatal("startup service did not issue the Hub API token")
	}
	hub := launchMongoWorkbenchHub(t, ctx, hubBin, url, projectID, workflowID, runner.RunnerID, platformToken.Token)
	var receipt mongoWorkbenchHubDispatch
	awaitMongoWorkbench(t, ctx, "Hub association with the binary execution service", func() bool {
		receipt = hub.submit()
		return receipt.RunID != "" && receipt.TaskID == hub.taskID && receipt.Key != ""
	})
	api := startMongoFixtureProcess(t, root, "execution-api", executionBin, env, runtimeArgs("api")...)
	apiURL := executionProcessURL(t, ctx, api)
	path := "/api/runs/" + receipt.RunID
	var run domain.Run
	awaitMongoWorkbench(t, ctx, "binary Runner completing the script and reaching review", func() bool {
		call(apiURL, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
		if run.Status == "failed" {
			t.Fatalf("run failed at startup: %+v", run.Nodes["proof"])
		}
		gate := run.Nodes["gate"]
		return gate != nil && gate.Status == "waiting_approval" && (!scenario.rework || run.Status == "waiting")
	})
	if node := run.Nodes["proof"]; node == nil || node.Status != "succeeded" || !strings.Contains(node.Output, proof) {
		t.Fatal("review gate was not produced by the assigned real Runner script")
	}
	if withGit {
		git.assertCheckout(t, run, run.Nodes["proof"].Output)
		var artifactID string
		for _, saved := range run.Artifacts {
			if saved.NodeID == "proof" && saved.Name == "checkout-proof" {
				artifactID = saved.ID
				break
			}
		}
		if artifactID == "" {
			t.Fatal("the run record omitted the checkout proof artifact")
		}
		var artifact string
		call(apiURL, http.MethodGet, path+"/artifacts/"+artifactID, nil, viewer, http.StatusOK, &artifact)
		if artifact != git.commit+"\n"+run.Repositories[0].WorkBranch+"\n"+proof+"\n" {
			t.Fatal("downloaded checkout artifact differs from the Runner proof or exposed the Git credential")
		}
		runnerStore, err := executionmongo.OpenRunnersRepo(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, queued := range runnerStore.RunnerTasks() {
			if queued.RunID != run.ID || queued.NodeID != "proof" {
				continue
			}
			task, ok := runnerStore.RunnerTask(queued.ID)
			if !ok || task.Invocation == nil || !task.Invocation.VerifiedGitHTTPS ||
				len(task.Invocation.GitHTTPCredentials) != 0 || len(task.Invocation.GitHTTPSOrigins) != 0 {
				t.Fatal("the durable task did not preserve checkout intent without claim-only credentials and origin policy")
			}
			found = true
		}
		if !found || strings.Contains(runnerProcess.logs(), git.token) {
			t.Fatal("could not verify the durable checkout attempt or the Runner logged a Git credential")
		}
	}
	launchBrowser := func(script string, extraEnv ...string) {
		t.Helper()
		browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/"+script)
		browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+apiURL, "MANTIS_TEST_EXECUTION_RUN="+receipt.RunID,
			"MANTIS_TEST_EXECUTION_PROJECT="+projectID, "MANTIS_TEST_EXECUTION_VIEWER="+viewer.Value, "MANTIS_TEST_EXECUTION_REVIEWER="+reviewer.Value)
		browser.Env = append(browser.Env, extraEnv...)
		output, err := browser.CombinedOutput()
		clean := strings.NewReplacer(viewer.Value, "[redacted]", reviewer.Value, "[redacted]",
			platformToken.Token, "[redacted]", binding.Code, "[redacted]").Replace(strings.TrimSpace(string(output)))
		if err != nil {
			t.Fatalf("packaged MongoDB workbench %s: %v\n%s", script, err, clean)
		}
		t.Logf("packaged Chromium receipt %s", clean)
	}
	gate := run.Nodes["gate"]
	initialGateAttempt := gate.Attempt
	if scenario.rework {
		if run.AdmissionState != "held" || !run.WorkspaceCleanedAt.IsZero() || run.UsesConversationWorkspace() ||
			run.ExecutionContext.ParentRunID != "" || initialGateAttempt != 1 || run.Nodes["proof"].Attempt != 1 ||
			!strings.Contains(run.Nodes["proof"].Output, "rework-original-workspace=seeded") {
			t.Fatal("the native Runner did not open the first review on its held original workspace")
		}
		oldDecision := domain.HumanDecision{NodeID: gate.NodeID, Expected: &domain.NodeDecisionExpectation{
			Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount,
		}}
		launchBrowser("mongodb-execution-rework.mjs")
		call(apiURL, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
		gate = run.Nodes["gate"]
		if run.ID != receipt.RunID || run.AdmissionState != "held" || run.ExecutionContext.ExecutionRunnerID != runner.RunnerID ||
			gate == nil || gate.Status != "waiting_approval" || gate.Attempt != initialGateAttempt+1 ||
			run.Nodes["proof"].Attempt != 2 || !strings.Contains(run.Nodes["proof"].Output, "rework-original-workspace=yes") {
			t.Fatal("the same dispatch did not return to review after reworking its original Runner workspace")
		}
		call(apiURL, http.MethodPost, path+"/approve", oldDecision, reviewer, http.StatusConflict, nil)
		assertMongoBinaryReworkEvidence(t, ctx, db, run.ID, runner.RunnerID)
	}
	decision := domain.HumanDecision{NodeID: gate.NodeID, Context: "reviewed across execution processes", Expected: &domain.NodeDecisionExpectation{
		Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount,
	}}
	call(apiURL, http.MethodPost, path+"/approve", decision, viewer, http.StatusForbidden, nil)
	if scenario.rework {
		launchBrowser("mongodb-execution-approval.mjs", "MANTIS_TEST_EXECUTION_SKIP_REPLAY=1")
	} else if playwright := os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT"); playwright != "" && !separateWorker {
		launchBrowser("mongodb-execution-approval.mjs")
	} else {
		call(apiURL, http.MethodPost, path+"/approve", decision, reviewer, http.StatusOK, nil)
	}
	call(apiURL, http.MethodPost, path+"/approve", decision, reviewer, http.StatusConflict, nil)
	hub.verifyReviewedChecklist(receipt.RunID, receipt.Key)
	call(apiURL, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
	gate = run.Nodes["gate"]
	if run.Status != "succeeded" || gate == nil || gate.Approval == nil || gate.Approval.UserID != reviewerID || run.ExecutionContext.ExecutionRunnerID != runner.RunnerID {
		t.Fatal("the approved original run and Runner association did not persist across processes")
	}
	if scenario.rework && (gate.Approval.Attempt != initialGateAttempt+1 || run.ID != receipt.RunID) {
		t.Fatal("Hub approval did not complete the second gate attempt on the original run")
	}
	call(apiURL, http.MethodGet, "/api/analytics", nil, owner, http.StatusNotImplemented, nil)
}

func assertMongoBinaryReworkEvidence(t *testing.T, ctx context.Context, db *mongo.Database, runID, runnerID string) {
	t.Helper()
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	durable, ok := runs.RunState(runID)
	if !ok {
		t.Fatal("could not read the original MongoDB run and its decision history")
	}
	rejections := 0
	for _, event := range durable.Events {
		if event.Type == "gate.rejected" && event.NodeID == "gate" {
			rejections++
		}
	}
	if rejections != 1 {
		t.Fatalf("wanted exactly one persisted rejection for the original gate, got %d", rejections)
	}

	registry, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	var workspace string
	tasks := make(map[string]bool)
	for _, task := range registry.RunnerTasks() {
		if task.RunID != runID || task.NodeID != "proof" {
			continue
		}
		if task.RunnerID != runnerID || task.Status != domain.RunnerTaskSuccess || task.Attempt != 1 ||
			task.Workspace == "" || workspace != "" && task.Workspace != workspace {
			t.Fatal("the native Runner proof tasks did not succeed on the same original workspace")
		}
		workspace = task.Workspace
		tasks[task.ID] = true
	}
	if len(tasks) != 2 {
		t.Fatalf("wanted two distinct successful Runner tasks for the proof node, got %d", len(tasks))
	}
}

func mongoExecutionHTTPCall(t *testing.T, ctx context.Context) func(string, string, string, any, *http.Cookie, int, any) *http.Cookie {
	return func(base, method, path string, payload any, session *http.Cookie, want int, output any) *http.Cookie {
		t.Helper()
		var input io.Reader
		if payload != nil {
			body, err := json.Marshal(payload)
			if err != nil {
				t.Fatal(err)
			}
			input = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, base+path, input)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", base)
		if session != nil {
			req.AddCookie(session)
		}
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != want {
			detail, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
			t.Fatalf("execution %s %s returned %d, want %d: %s", method, path, response.StatusCode, want, detail)
		}
		if raw, ok := output.(*string); ok {
			body, err := io.ReadAll(io.LimitReader(response.Body, 4096))
			if err != nil {
				t.Fatal(err)
			}
			*raw = string(body)
		} else if output != nil {
			if err := json.NewDecoder(response.Body).Decode(output); err != nil {
				t.Fatal(err)
			}
		}
		for _, cookie := range response.Cookies() {
			if cookie.Name == authCookieName && cookie.HttpOnly && cookie.Value != "" {
				return cookie
			}
		}
		return nil
	}
}

type mongoFixtureProcess struct {
	done    <-chan struct{}
	exitErr *error
	logPath string
	stop    func()
}

func startMongoFixtureProcess(t *testing.T, dir, name, binary string, env []string, args ...string) mongoFixtureProcess {
	t.Helper()
	logPath := filepath.Join(dir, name+".log")
	output, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = output.Close() })
	cmd := exec.Command(binary, args...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = dir, env, output, output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = cmd.Wait()
		close(done)
	}()
	process := mongoFixtureProcess{done: done, exitErr: &exitErr, logPath: logPath}
	process.stop = func() {
		select {
		case <-done:
			if exitErr != nil {
				t.Errorf("%s exited: %v\n%s", name, exitErr, process.logs())
			}
			return
		default:
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
			if exitErr != nil {
				t.Errorf("%s exited: %v\n%s", name, exitErr, process.logs())
			}
		case <-time.After(8 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Errorf("%s did not stop gracefully\n%s", name, process.logs())
		}
	}
	t.Cleanup(process.stop)
	return process
}

func (p mongoFixtureProcess) requireRunning(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		t.Fatalf("fixture process exited: %v\n%s", *p.exitErr, p.logs())
	default:
	}
}

func (p mongoFixtureProcess) logs() string {
	out, _ := os.ReadFile(p.logPath)
	return string(out)
}

func executionProcessURL(t *testing.T, ctx context.Context, p mongoFixtureProcess) string {
	t.Helper()
	var address string
	awaitMongoWorkbench(t, ctx, "audited execution startup", func() bool {
		p.requireRunning(t)
		for _, line := range strings.Split(p.logs(), "\n") {
			if _, base, found := strings.Cut(line, " listening on http://127.0.0.1:"); found && len(base) > 0 {
				address = "http://127.0.0.1:" + strings.TrimSpace(base)
				return true
			}
		}
		return false
	})
	return address
}

func executionBinaryTestEnv(settings ...string) []string {
	processCoverageDir := os.Getenv("MANTIS_TEST_PROCESS_COVERAGE_DIR")
	var env []string
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "AGENTFLOW_") || strings.HasPrefix(entry, "MANTIS_") ||
			processCoverageDir != "" && strings.HasPrefix(entry, "GOCOVERDIR=") {
			continue
		}
		env = append(env, entry)
	}
	if processCoverageDir != "" {
		// go test -cover sets GOCOVERDIR for the test process. Keep native
		// Execution and Runner counters in the fixture's separate directory.
		env = append(env, "GOCOVERDIR="+processCoverageDir)
	}
	return append(env, settings...)
}

func TestExecutionBinaryCoverageDirectory(t *testing.T) {
	for _, tc := range []struct{ name, processDir, want string }{
		{"ordinary", "", "/test-coverage"},
		{"instrumented parent", "/native-coverage", "/native-coverage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GOCOVERDIR", "/test-coverage")
			t.Setenv("MANTIS_TEST_PROCESS_COVERAGE_DIR", tc.processDir)
			var coverageEntries []string
			for _, entry := range executionBinaryTestEnv() {
				if strings.HasPrefix(entry, "GOCOVERDIR=") {
					coverageEntries = append(coverageEntries, entry)
				}
			}
			if len(coverageEntries) != 1 || coverageEntries[0] != "GOCOVERDIR="+tc.want {
				t.Fatalf("native coverage entries = %q, want exactly GOCOVERDIR=%s", coverageEntries, tc.want)
			}
		})
	}
}
