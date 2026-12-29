// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const (
	cutoverFixtureAPIPasswordEnv    = "MANTIS_EXECUTION_SCYLLADB_TEST_CUTOVER_API_PASSWORD"
	cutoverFixtureWorkerPasswordEnv = "MANTIS_EXECUTION_SCYLLADB_TEST_CUTOVER_WORKER_PASSWORD"
	cutoverFixtureLogin             = "cutover-fixture-operator"
)

func (f mysqlScyllaHandoffFixture) testScyllaCutoverRuntimeFixture(t *testing.T, candidate reverseCandidateFixture,
	auditorRole, auditorPassword, apiPassword, workerPassword string, terminal []byte, historicalRunID string, overgrant bool,
	control func(string), archivedRunIDs ...string,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	authorization := scyllaReverseReceiptDigest(terminal)
	env := []string{"AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true"}
	for _, setting := range f.environment(f.cli.source) {
		name, _, _ := strings.Cut(setting, "=")
		switch name {
		case executionScyllaEnv + "HOSTS", executionScyllaEnv + "PORT", executionScyllaEnv + "DATACENTER",
			executionScyllaEnv + "KEYSPACE", executionScyllaEnv + "TLS_SERVER_NAME", executionScyllaEnv + "CA_FILE",
			"AGENTFLOW_SESSION_SECRET", scyllaMigrationSourceEnv, scyllaOfflineEnv + "ADMIN_USERNAME",
			scyllaOfflineEnv + "STAGE_USERNAME", scyllaOfflineEnv + "VERIFY_USERNAME":
			env = append(env, setting)
		}
	}
	env = append(env, scyllaCutoverRuntimeEnv+"AUDITOR_USERNAME="+auditorRole,
		scyllaReturnAuditorPasswordEnv+"="+auditorPassword, reverseMySQLReaderEnv+"="+candidate.readerDSN)
	command := func(role, username, password, digest, addr string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, f.cli.binary, "-db-driver=scylladb", "-role="+role, "-addr="+addr, "-worker-concurrency=1")
		cmd.Dir = f.cli.workdir
		cmd.Env = append(append([]string{}, env...), scyllaCutoverRuntimeEnv+"USERNAME="+username,
			scyllaCutoverRuntimeEnv+"PASSWORD="+password, scyllaCutoverRuntimeEnv+"AUTHORIZATION_SHA256="+digest)
		return cmd
	}
	cfg := f.candidate.Administrator
	cfg.Username, cfg.Password = auditorRole, auditorPassword
	openReader := func(phase string) *gocql.Session {
		t.Helper()
		t.Logf("SCYLLA_CUTOVER_OBSERVER phase=%s state=connecting", phase)
		reader, err := scylladb.OpenConnection(ctx, cfg)
		if err != nil {
			reason := "connection"
			if ctx.Err() != nil {
				reason = "context-ended"
			}
			t.Fatalf("cutover observer failed phase=%s reason=%s", phase, reason)
		}
		t.Logf("SCYLLA_CUTOVER_OBSERVER phase=%s state=connected", phase)
		return reader
	}
	reader := openReader("initial")
	defer func() { reader.Close() }()
	reportControl := func(phase string) {
		t.Helper()
		reader.Close()
		control(phase)
		reader = openReader(phase)
	}
	heartbeats := func() map[string]string {
		t.Helper()
		ret := map[string]string{}
		rows := reader.QueryWithContext(ctx, "SELECT role,instance_id FROM "+f.table("engine_instances")).Consistency(gocql.LocalQuorum).Iter()
		var role, id string
		for rows.Scan(&role, &id) {
			if (role != "api" && role != "worker") || ret[role] != "" || id == "" {
				t.Fatal("unexpected active engine in the isolated runtime fixture")
			}
			ret[role] = id
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("could not audit active cutover engines: %v", err)
		}
		return ret
	}
	redact := reverseHandoffFixtureRedactor(append(append([]string{}, f.cli.secrets...), auditorPassword, apiPassword, workerPassword, candidate.readerDSN))
	const addr = "127.0.0.1:0"
	assertRefusal := func(cmd *exec.Cmd, expected string, existingHeartbeats map[string]string) {
		t.Helper()
		output, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(output), expected) ||
			strings.Contains(string(output), " listening on ") || strings.Contains(string(output), " Worker ready ") {
			t.Fatalf("expected cutover refusal %q before serving, got %v: %s", expected, err, redact.Replace(string(output)))
		}
		if observed := heartbeats(); !maps.Equal(existingHeartbeats, observed) {
			t.Fatalf("a refused cutover changed the active engine identities: before=%v after=%v", existingHeartbeats, observed)
		}
	}
	reject := func(cmd *exec.Cmd, expected string) {
		t.Helper()
		assertRefusal(cmd, expected, nil)
	}
	if overgrant {
		// The controller has read back both grant sets. Only the API has
		// an extra journal permission. Use the normal bound process and
		// its real terminal digest without issuing any journal mutation.
		if len(heartbeats()) != 0 {
			t.Fatal("overgrant refusal requires an idle runtime")
		}
		reject(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr),
			"ScyllaDB runtime cutover failed during candidate identity, roles and immutable journals")
		t.Log("RECOMMISSION_CUTOVER_OVERGRANT verified API refusal before serving or heartbeat with excess v29 journal MODIFY")
		return
	}
	reject(command("api", cutoverFixtureAPIRole, apiPassword, strings.Repeat("0", 64), addr), "SHA-256")
	reject(command("worker", f.intent.RuntimeRole, workerPassword, authorization, addr), "exact terminal authorization for this service")
	func() {
		mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only = OFF")
		defer mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only = ON")
		reject(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr), "original MySQL baseline")
	}()
	func() {
		candidate.exec(t, "SET PERSIST_ONLY super_read_only = OFF")
		defer candidate.exec(t, "SET PERSIST_ONLY super_read_only = ON")
		reject(command("worker", cutoverFixtureWorkerRole, workerPassword, authorization, addr), "returned MySQL archive")
	}()
	planCommand := func(action, digest string) *exec.Cmd {
		cmd := command("api", cutoverFixtureAPIRole, apiPassword, digest, addr)
		cmd.Args = []string{cmd.Path, "-db-driver=scylladb", "-db-action=" + action}
		return cmd
	}
	reject(planCommand(executionScyllaCutoverBusinessReportPlan, strings.Repeat("0", 64)), "SHA-256")
	reject(planCommand(executionScyllaCutoverRunFamilyPlan, authorization), "requires the verified cutover report release")
	planOutput, err := planCommand(executionScyllaCutoverBusinessReportPlan, authorization).CombinedOutput()
	var reportPlan executionstorage.Audit
	if err != nil || json.Unmarshal(planOutput, &reportPlan) != nil || reportPlan.Version != 29 || reportPlan.TargetVersion != 42 ||
		len(reportPlan.History) != 29 || len(reportPlan.Pending) != 13 || len(reportPlan.Attempts) != 0 ||
		reportPlan.History[28].Filename != "029_execution_mysql_runtime_cutover.cql" || reportPlan.History[28].BatchID == "" ||
		reportPlan.Pending[0].Filename != "030_execution_business_domains.cql" || reportPlan.Pending[12].Filename != "042_execution_native_mr_tracker.cql" || len(heartbeats()) != 0 {
		t.Fatalf("expected a read-only v29 to v42 catalog plan, got %v: %s", err, redact.Replace(string(planOutput)))
	}
	t.Log("RECOMMISSION_CUTOVER_REPORT_CATALOG_PLAN verified exact v29 history, 13 pending releases, wrong-digest refusal and no heartbeat")

	startAPI := func(address string) (*cutoverFixtureProcess, string) {
		t.Helper()
		p := startCutoverFixtureProcess(t, command("api", cutoverFixtureAPIRole, apiPassword, authorization, address), redact)
		var base string
		awaitCutoverFixture(t, ctx, "ordinary API listener", func() bool {
			const prefix = "Mantis execution api listening on "
			_, trailing, found := strings.Cut(p.runningLog(t), prefix)
			base, _, _ = strings.Cut(trailing, "\n")
			return found && strings.HasPrefix(base, "http://127.0.0.1:")
		})
		return p, base
	}
	startWorker := func() *cutoverFixtureProcess {
		t.Helper()
		p := startCutoverFixtureProcess(t, command("worker", cutoverFixtureWorkerRole, workerPassword, authorization, addr), redact)
		awaitCutoverFixture(t, ctx, "ordinary Worker readiness", func() bool {
			return strings.Contains(p.runningLog(t), "ScyllaDB execution Worker ready")
		})
		return p
	}
	api, base := startAPI(addr)
	worker := startWorker()
	started := heartbeats()
	if started["api"] == "" || started["worker"] == "" {
		t.Fatal("ordinary API and Worker did not publish distinct role heartbeats")
	}
	var session *http.Cookie
	call := func(method, path string, body, result any, status int) []*http.Cookie {
		t.Helper()
		var raw []byte
		if body != nil {
			var err error
			raw, err = json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
		}
		req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("Origin", base)
		if session != nil {
			req.AddCookie(session)
		}
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("%s %s transport: %v", method, path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != status {
			data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, resp.StatusCode, status, redact.Replace(string(data)))
		}
		if result != nil {
			if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
				t.Fatalf("%s %s response: %v", method, path, err)
			}
		}
		return resp.Cookies()
	}
	var identity struct{ User domain.User }
	cookies := call(http.MethodPost, "/api/auth/register", map[string]string{
		"login": cutoverFixtureLogin, "password": "isolated-cutover-operator-passphrase",
	}, &identity, http.StatusOK)
	for _, cookie := range cookies {
		if cookie.Name == "agentflow_user" && cookie.Value != "" && cookie.HttpOnly {
			session = cookie
			break
		}
	}
	if session == nil || identity.User.ID <= 0 {
		t.Fatal("ordinary API did not authenticate the new operator")
	}
	// Historical actor identifiers are archived separately from login accounts.
	// Give the new operator access to the restored project with the documented
	// platform-admin allowlist after the ordinary registration has committed.
	api.stop(t)
	env = append(env, "AGENTFLOW_PLATFORM_ADMINS="+cutoverFixtureLogin)
	api, base = startAPI(strings.TrimPrefix(base, "http://"))
	started = heartbeats()
	if started["api"] == "" || started["worker"] == "" {
		t.Fatal("the restarted inspection API or the existing Worker lost its heartbeat")
	}
	const project, workflow, sandbox = "cutover-workbench", "cutover-workflow", "cutover-sandbox"
	const proof = "Mantis v29 Runner proof"
	call(http.MethodPut, "/api/projects", domain.Project{ID: project, Name: "Cutover runtime", OwnerID: identity.User.ID}, nil, http.StatusOK)
	call(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandbox, ProjectID: project, Name: "Native proof",
		Driver: domain.SandboxDriverNative}, nil, http.StatusOK)
	call(http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflow, ProjectID: project, Name: "Cutover with review",
		SandboxProfileID: sandbox,
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Type: "script", Name: "Proof", Script: "printf '%s\\n' '" + proof + "'; printf '%s' '" + proof + "' > proof.txt",
				ArtifactOutputs: []domain.ArtifactContract{{Name: "proof", Path: "proof.txt", Required: true}}},
			{ID: "gate", Type: "approval", Name: "Review"},
		},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}},
	}, nil, http.StatusOK)
	call(http.MethodPost, "/api/workflows/"+workflow+"/publish", nil, nil, http.StatusOK)
	var bind struct{ Code string }
	call(http.MethodPost, "/api/runners/bind-codes", nil, &bind, http.StatusOK)
	if bind.Code == "" {
		t.Fatal("ordinary API did not issue a Runner binding")
	}
	runnerRoot := t.TempDir()
	runnerState, workspace := filepath.Join(runnerRoot, "runner.json"), filepath.Join(runnerRoot, "workspace")
	runnerCmd := exec.CommandContext(ctx, os.Getenv(scyllaRecommissionRunnerFixtureBinaryEnv), "-server", base, "-name", "v29-cutover",
		"-state", runnerState, "-workspace", workspace, "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
	runnerCmd.Env = []string{"PATH=" + os.Getenv("PATH"), "AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + bind.Code}
	runner := startCutoverFixtureProcess(t, runnerCmd, reverseHandoffFixtureRedactor([]string{bind.Code}))
	var runnerID string
	awaitCutoverFixture(t, ctx, "actual Runner online", func() bool {
		runner.runningLog(t)
		var state struct{ RunnerID string }
		data, err := os.ReadFile(runnerState)
		if err != nil || json.Unmarshal(data, &state) != nil || state.RunnerID == "" {
			return false
		}
		var listed []domain.Runner
		call(http.MethodGet, "/api/runners?mine=1", nil, &listed, http.StatusOK)
		for _, item := range listed {
			if item.ID == state.RunnerID && item.Status == domain.RunnerStatusOnline && item.OwnerUserID == identity.User.ID {
				runnerID = item.ID
				return true
			}
		}
		return false
	})
	call(http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", map[string][]string{"projectIds": {project}}, nil, http.StatusOK)

	read := func(id string) domain.Run {
		var run domain.Run
		call(http.MethodGet, "/api/runs/"+id, nil, &run, http.StatusOK)
		return run
	}
	var historical []domain.Run
	for _, id := range append([]string{historicalRunID}, archivedRunIDs...) {
		run := read(id)
		if run.ID != id || run.Status != "succeeded" {
			t.Fatal("the ordinary API could not read the original completed run")
		}
		historical = append(historical, run)
	}
	readHistoricalProject := func() string {
		t.Helper()
		var projects []domain.Project
		call(http.MethodGet, "/api/projects", nil, &projects, http.StatusOK)
		for _, item := range projects {
			if item.ID == myScyllaFixtureProject && item.Name != "" {
				return item.Name
			}
		}
		t.Fatal("the ordinary API omitted the restored project")
		return ""
	}
	historicalProjectName := readHistoricalProject()
	dispatch := func(workflowID, key string) domain.Run {
		var run domain.Run
		call(http.MethodPost, "/api/runs/dispatch", map[string]string{"projectId": project, "workflowId": workflowID,
			"dispatchKey": key, "runnerId": runnerID}, &run, http.StatusCreated)
		if run.ID == "" || run.ExecutionContext.ExecutionRunnerID != runnerID {
			t.Fatal("ordinary dispatch did not pin the Runner")
		}
		return run
	}
	verifySettled := func(key, id, status string) {
		var receipt struct {
			ID, Status      string
			CancelRequested bool
			Settled         bool `json:"dispatchSettled"`
		}
		awaitCutoverFixture(t, ctx, "persisted dispatch and workspace cleanup", func() bool {
			call(http.MethodGet, "/api/runs/by-dispatch-key/"+url.PathEscape(key)+"?projectId="+project, nil, &receipt, http.StatusOK)
			if !receipt.Settled {
				return false
			}
			if receipt.ID != id || receipt.Status != status || receipt.CancelRequested {
				t.Fatalf("unexpected settled dispatch for %s: %+v", key, receipt)
			}
			return true
		})
		if _, err := os.Stat(filepath.Join(workspace, "runs", id, "workspace")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("settled run retained its workspace: %v", err)
		}
	}
	execute := func(key string) domain.Run {
		dispatched := dispatch(workflow, key)
		var waiting domain.Run
		awaitCutoverFixture(t, ctx, "actual Runner script followed by manual approval", func() bool {
			runner.runningLog(t)
			worker.runningLog(t)
			waiting = read(dispatched.ID)
			if domain.TerminalRunStatus(waiting.Status) {
				t.Fatalf("run reached %s before approval: %+v", waiting.Status, waiting.Nodes["proof"])
			}
			return waiting.Status == "waiting" && waiting.Nodes["gate"] != nil && waiting.Nodes["gate"].Status == "waiting_approval"
		})
		if node := waiting.Nodes["proof"]; node == nil || node.Attempt != 1 || !strings.Contains(node.Output, proof) {
			t.Fatal("original Runner output is missing from the pending review")
		}
		gate := waiting.Nodes["gate"]
		call(http.MethodPost, "/api/runs/"+waiting.ID+"/approve", domain.HumanDecision{NodeID: gate.NodeID, Context: "Reviewed v29 proof",
			Expected: &domain.NodeDecisionExpectation{Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}, nil, http.StatusOK)
		verifySettled(key, waiting.ID, "succeeded")
		finished := read(waiting.ID)
		node := finished.Nodes["gate"]
		if finished.Status != "succeeded" || node == nil || node.Approval == nil || node.Approval.UserID != identity.User.ID {
			t.Fatal("original run lost its approved terminal decision")
		}
		var scriptArtifact, approvalArtifact bool
		for _, artifact := range finished.Artifacts {
			scriptArtifact = scriptArtifact || (artifact.NodeID == "proof" && artifact.Name == "proof" && artifact.ID != "")
			approvalArtifact = approvalArtifact || (artifact.NodeID == "gate" && artifact.Name == "decision" && artifact.ID != "")
		}
		if !scriptArtifact || !approvalArtifact {
			t.Fatal("original run did not retain both the Runner and approval artifacts")
		}
		return finished
	}
	first, second := execute("cutover-ordinary-one"), execute("cutover-ordinary-two")
	if first.ID == second.ID {
		t.Fatal("distinct requests shared a Run")
	}
	const cancelWorkflow, cancelKey = "cutover-cancel-workflow", "cutover-active-cancel"
	call(http.MethodPut, "/api/workflows", domain.WorkflowDefinition{
		ID: cancelWorkflow, ProjectID: project, Name: "Cutover active cancellation", SandboxProfileID: sandbox,
		Nodes: []domain.WorkflowNode{{ID: "script", Name: "Long-running script", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
			Script: "printf started > started\nexec /bin/sleep 300"}},
	}, nil, http.StatusOK)
	call(http.MethodPost, "/api/workflows/"+cancelWorkflow+"/publish", nil, nil, http.StatusOK)
	active := dispatch(cancelWorkflow, cancelKey)
	marker := filepath.Join(workspace, "runs", active.ID, "workspace", "started")
	awaitCutoverFixture(t, ctx, "live Runner script before cancellation", func() bool {
		runner.runningLog(t)
		worker.runningLog(t)
		run := read(active.ID)
		if domain.TerminalRunStatus(run.Status) {
			t.Fatalf("run reached %s before active cancellation", run.Status)
		}
		body, err := os.ReadFile(marker)
		return run.Status == "running" && err == nil && string(body) == "started"
	})
	call(http.MethodPost, "/api/runs/"+active.ID+"/cancel", nil, nil, http.StatusOK)
	verifyCancelled := func() domain.Run {
		t.Helper()
		verifySettled(cancelKey, active.ID, "cancelled")
		run := read(active.ID)
		node := run.Nodes["script"]
		if run.ID != active.ID || run.Status != "cancelled" || run.CancelRequested ||
			node == nil || node.Status != "cancelled" || node.Attempt != 1 {
			t.Fatalf("original script cancellation was not preserved: status=%s node=%+v", run.Status, node)
		}
		return run
	}
	cancelled := verifyCancelled()
	worker.stop(t)
	api.stop(t)
	if len(heartbeats()) != 0 {
		t.Fatal("graceful cutover shutdown left active engine records")
	}
	api, base = startAPI(strings.TrimPrefix(base, "http://"))
	worker = startWorker()
	restarted := heartbeats()
	if restarted["api"] == "" || restarted["worker"] == "" ||
		restarted["api"] == started["api"] || restarted["worker"] == started["worker"] {
		t.Fatal("API or Worker restart reused its prior process heartbeat")
	}
	for i, original := range []domain.Run{first, second} {
		key := []string{"cutover-ordinary-one", "cutover-ordinary-two"}[i]
		verifySettled(key, original.ID, original.Status)
		if restored := read(original.ID); restored.Revision != original.Revision || restored.Status != original.Status ||
			restored.Nodes["gate"] == nil || restored.Nodes["gate"].Approval == nil || restored.Nodes["gate"].Approval.UserID != identity.User.ID {
			t.Fatal("restart changed the original Run revision or approval")
		}
		if replayed := dispatch(workflow, key); replayed.ID != original.ID {
			t.Fatal("restart changed the original idempotent dispatch result")
		}
	}
	if restored := verifyCancelled(); restored.Revision != cancelled.Revision {
		t.Fatal("restart changed the cancelled Run revision")
	}
	if replayed := dispatch(cancelWorkflow, cancelKey); replayed.ID != active.ID {
		t.Fatal("restart replaced the cancelled dispatch")
	}
	t.Log("RECOMMISSION_CUTOVER_ACTIVE_CANCEL verified live Runner cancellation, workspace removal and original dispatch after restart")
	for _, original := range historical {
		if after := read(original.ID); after.ID != original.ID || after.Revision != original.Revision || after.Status != original.Status {
			t.Fatal("ordinary writes or restart changed the original cutover history")
		}
	}
	if readHistoricalProject() != historicalProjectName {
		t.Fatal("ordinary writes or restart changed the restored project name")
	}
	execute("cutover-after-restart")
	runner.stop(t)
	worker.stop(t)
	api.stop(t)
	if len(heartbeats()) != 0 {
		t.Fatal("cutover runtime processes left live heartbeat records")
	}
	t.Log("RECOMMISSION_CUTOVER_RUNTIME verified ordinary API and Worker, real Runner, approvals, durable restart and both MySQL fences")
	if len(archivedRunIDs) != 0 {
		t.Log("SCYLLA_REPORT_RETURN_RUNTIME verified original report Run, normal API approvals, native Runner and fenced restart")
		catalogCommand := func(action, adminPassword string) *exec.Cmd {
			cmd := exec.CommandContext(ctx, f.cli.binary, "-db-driver=scylladb", "-db-action="+action)
			cmd.Dir = f.cli.workdir
			cmd.Env = append(append([]string{}, env...), scyllaCutoverRuntimeEnv+"USERNAME="+cutoverFixtureAPIRole,
				scyllaCutoverRuntimeEnv+"AUTHORIZATION_SHA256="+authorization)
			if adminPassword != "" {
				cmd.Env = append(cmd.Env, scyllaOfflineEnv+"ADMIN_PASSWORD="+adminPassword)
			}
			return cmd
		}
		reject(catalogCommand(verifyScyllaCutoverBusinessDomains, ""), "candidate identity, roles and immutable journals")
		reportControl("cutover-report-install")
		adminPassword := f.candidate.Administrator.Password
		if adminPassword == "" {
			t.Fatal("missing dedicated v30 administrator fixture credential")
		}
		reportDirectory, err := catalogCommand(installScyllaCutoverBusinessDomains, adminPassword).CombinedOutput()
		var installed scylladb.MySQLScyllaCutoverBusinessDomainReceipt
		if err != nil || json.Unmarshal(reportDirectory, &installed) != nil || installed.VerifiedCutoverSHA256 != authorization ||
			installed.Release.Version != 30 || installed.Release.BatchID == "" || installed.Release.Applied == "" || installed.TableID == (gocql.UUID{}) {
			t.Fatalf("v30 report directory did not produce a valid installation receipt: %v: %s", err, redact.Replace(string(reportDirectory)))
		}
		if again, err := catalogCommand(installScyllaCutoverBusinessDomains, adminPassword).CombinedOutput(); err != nil || !bytes.Equal(again, reportDirectory) {
			t.Fatalf("v30 report directory install replay changed: %v: %s", err, redact.Replace(string(again)))
		}
		reportControl("cutover-report-verify")
		if verified, err := catalogCommand(verifyScyllaCutoverBusinessDomains, "").CombinedOutput(); err != nil || !bytes.Equal(verified, reportDirectory) {
			t.Fatalf("independent v30 report directory receipt differs: %v: %s", err, redact.Replace(string(verified)))
		}
		reportControl("cutover-report-reopen")
		reject(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr), "catalog verification failed")
		wrong := command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr)
		wrong.Env = append(wrong.Env, scyllaCutoverBusinessDigest+"="+strings.Repeat("0", 64))
		reject(wrong, "catalog verification failed")
		env = append(env, scyllaCutoverBusinessDigest+"="+scyllaReverseReceiptDigest(reportDirectory))
		api, base = startAPI(strings.TrimPrefix(base, "http://"))
		worker = startWorker()
		if !strings.Contains(worker.runningLog(t), "schema_version=30") || read(first.ID).Revision != first.Revision ||
			dispatch(workflow, "cutover-ordinary-one").ID != first.ID || readHistoricalProject() != historicalProjectName {
			t.Fatal("v30 did not preserve ordinary and original project history")
		}
		for _, original := range historical {
			if after := read(original.ID); after.ID != original.ID || after.Revision != original.Revision || after.Status != original.Status {
				t.Fatal("v30 directory installation changed the imported Run")
			}
		}
		var earlierIssue domain.Issue
		call(http.MethodPost, "/api/issues", domain.Issue{ProjectID: project, Title: "Requirement before business scope"}, &earlierIssue, http.StatusOK)
		if earlierIssue.ID == "" || earlierIssue.ProjectID != project {
			t.Fatal("v30 did not preserve ordinary Issue creation")
		}
		worker.stop(t)
		api.stop(t)
		if len(heartbeats()) != 0 {
			t.Fatal("v30 cutover runtime left heartbeat records")
		}
		t.Log("RECOMMISSION_CUTOVER_REPORT_DIRECTORY verified v30 offline install, independent receipt and pinned API and Worker restart")

		reportControl("cutover-scope-install")
		scopeInstall := catalogCommand(installScyllaCutoverBusinessScope, adminPassword)
		scopeOutput, err := scopeInstall.CombinedOutput()
		var installedScope scylladb.MySQLScyllaCutoverBusinessScopeReceipt
		if err != nil || json.Unmarshal(scopeOutput, &installedScope) != nil || installedScope.VerifiedCutoverSHA256 != authorization ||
			installedScope.VerifiedDirectorySHA256 != scyllaReverseReceiptDigest(reportDirectory) || len(installedScope.Releases) != 4 || len(installedScope.Tables) != 5 ||
			installedScope.Releases[0].Release != installed.Release || installedScope.Releases[3].Release.Version != 33 {
			t.Fatalf("v33 business report scope installation failed: %v: %s", err, redact.Replace(string(scopeOutput)))
		}
		reportControl("cutover-scope-verify")
		if verified, err := catalogCommand(verifyScyllaCutoverBusinessScope, "").CombinedOutput(); err != nil || !bytes.Equal(verified, scopeOutput) {
			t.Fatalf("v33 scope readback differs from its installation: %v: %s", err, redact.Replace(string(verified)))
		}
		reportControl("cutover-scope-reopen")
		reject(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr), "catalog verification failed")
		env[len(env)-1] = scyllaCutoverBusinessDigest + "=" + scyllaReverseReceiptDigest(scopeOutput)
		api, base = startAPI(strings.TrimPrefix(base, "http://"))
		worker = startWorker()
		if !strings.Contains(worker.runningLog(t), "schema_version=33") || read(first.ID).Revision != first.Revision ||
			dispatch(workflow, "cutover-ordinary-one").ID != first.ID || readHistoricalProject() != historicalProjectName {
			t.Fatal("v33 did not preserve pre-existing execution and original project history")
		}
		const domainID, newProject = "cutover-report-domain", "cutover-scope-project"
		call(http.MethodPut, "/api/business-domains?createOnly=true", domain.BusinessDomain{ID: domainID, Name: "Cutover report scope", Active: true}, nil, http.StatusOK)
		call(http.MethodPut, "/api/projects/"+project+"/business-domain", map[string]string{"businessDomainId": domainID, "reason": "Verified cutover scope"}, nil, http.StatusOK)
		var history []domain.BusinessDomainAssignment
		call(http.MethodGet, "/api/projects/"+project+"/business-domain/history", nil, &history, http.StatusOK)
		if len(history) != 1 || history[0].ProjectID != project || history[0].ToDomainID != domainID || history[0].ActorID != identity.User.ID {
			t.Fatal("v33 project assignment did not retain its original project and actor")
		}
		var unavailable struct{ Code string }
		call(http.MethodGet, "/api/business-domain-report", nil, &unavailable, http.StatusNotImplemented)
		if unavailable.Code != "fixed_execution_unsupported" {
			t.Fatal("v33 report fallback did not identify the unsupported aggregate")
		}
		call(http.MethodPut, "/api/projects", domain.Project{ID: newProject, Name: "Project after business scope", OwnerID: identity.User.ID}, nil, http.StatusOK)
		var newIssue domain.Issue
		call(http.MethodPost, "/api/issues", domain.Issue{ProjectID: newProject, Title: "Requirement after business scope"}, &newIssue, http.StatusOK)
		for _, issue := range []domain.Issue{earlierIssue, newIssue} {
			var id string
			key := fmt.Sprintf("%s:%d", issue.ProjectID, sha256.Sum256([]byte(issue.ID))[0]%8)
			query := "SELECT issue_id FROM " + f.table("business_report_issues") + " WHERE scope=? AND entry_kind=1 AND issue_id=?"
			if issue.ID == "" || reader.QueryWithContext(ctx, query, key, issue.ID).Consistency(gocql.LocalQuorum).Scan(&id) != nil || id != issue.ID {
				t.Fatal("v33 Issue scope lost pre-install backfill or live projection")
			}
			query = "SELECT project_id FROM " + f.table("business_report_projects") + " WHERE bucket=? AND entry_kind=1 AND project_id=?"
			bucket := int(sha256.Sum256([]byte(issue.ProjectID))[0] % 32)
			if reader.QueryWithContext(ctx, query, bucket, issue.ProjectID).Consistency(gocql.LocalQuorum).Scan(&id) != nil || id != issue.ProjectID {
				t.Fatal("v33 project scope lost pre-install backfill or live projection")
			}
		}
		worker.stop(t)
		api.stop(t)
		if len(heartbeats()) != 0 {
			t.Fatal("v33 cutover runtime left heartbeat records")
		}
		t.Log("RECOMMISSION_CUTOVER_REPORT_SCOPE verified v33 backfill, independent readback, scoped assignment and live project and Issue projections")

		reportControl("cutover-insight-install")
		insightOutput, err := catalogCommand(installScyllaCutoverInsight, adminPassword).CombinedOutput()
		var installedInsight scylladb.MySQLScyllaCutoverInsightReceipt
		if err != nil || json.Unmarshal(insightOutput, &installedInsight) != nil || installedInsight.VerifiedCutoverSHA256 != authorization ||
			installedInsight.VerifiedScopeSHA256 != scyllaReverseReceiptDigest(scopeOutput) || len(installedInsight.Releases) != 9 || len(installedInsight.Tables) != 9 ||
			installedInsight.Releases[3].Release != installedScope.Releases[3].Release || installedInsight.Releases[8].Release.Version != 38 {
			t.Fatalf("v38 Insight catalog did not attest its full release and predecessor: %v: %s", err, redact.Replace(string(insightOutput)))
		}
		reportControl("cutover-insight-verify")
		if verified, err := catalogCommand(verifyScyllaCutoverInsight, "").CombinedOutput(); err != nil || !bytes.Equal(verified, insightOutput) {
			t.Fatalf("independent v38 receipt differs from its installation: %v: %s", err, redact.Replace(string(verified)))
		}
		reportControl("cutover-insight-reopen")
		reject(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr), "catalog verification failed")
		env[len(env)-1] = scyllaCutoverBusinessDigest + "=" + scyllaReverseReceiptDigest(insightOutput)
		api, base = startAPI(strings.TrimPrefix(base, "http://"))
		worker = startWorker()
		if !strings.Contains(worker.runningLog(t), "schema_version=38") || readHistoricalProject() != historicalProjectName ||
			read(historical[0].ID).Revision != historical[0].Revision {
			t.Fatal("v38 did not reopen the original project and archived Run")
		}
		const insightSources = "/api/insights/v1/sources"
		listPath := insightSources + "?projectId=" + url.QueryEscape(myScyllaFixtureProject)
		var sources []domain.InsightSource
		call(http.MethodGet, listPath, nil, &sources, http.StatusOK)
		if len(sources) != 0 {
			t.Fatal("frozen Insight credentials appeared in the newly authorized live intake registry")
		}
		var newSource struct {
			Source domain.InsightSource `json:"source"`
			Token  string               `json:"token"`
		}
		call(http.MethodPost, insightSources, map[string]string{"projectId": myScyllaFixtureProject, "name": "Live observation after cutover"}, &newSource, http.StatusCreated)
		if newSource.Source.ID == "" || newSource.Source.ProjectID != myScyllaFixtureProject || !strings.HasPrefix(newSource.Token, "afi_") {
			t.Fatal("v38 did not issue a new credential scoped to the restored project")
		}
		finished := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
		observation := domain.InsightExecution{ID: "cutover-v38-observation", Type: "workflow_execution", ExternalExecutionID: "post-cutover-run",
			Workflow: domain.InsightWorkflow{ID: "post-cutover", Name: "Ordinary restored project"}, Status: "succeeded",
			StartedAt: finished.Add(-time.Second), FinishedAt: finished,
			Usage: []domain.InsightUsage{{Provider: "fixture", Model: "insight", InputTokens: 8, OutputTokens: 3, CostStatus: "unknown"}}}
		assertAccepted := func(status int, label string) {
			t.Helper()
			result := sendCutoverInsightObservation(t, ctx, base, newSource.Token, observation, status)
			if result.ID != observation.ID || result.SourceID != newSource.Source.ID || result.Status != label {
				t.Fatal("v38 Insight acknowledgement did not preserve the original observation identity")
			}
		}
		sendCutoverInsightObservation(t, ctx, base, "", observation, http.StatusUnauthorized)
		assertAccepted(http.StatusCreated, "accepted")
		assertAccepted(http.StatusOK, "duplicate")
		var count int64
		var complete bool
		query := "SELECT history_count,history_complete FROM " + f.table("insight_sources") + " WHERE source_id=? AND entry_kind=0 AND entry_id=''"
		if err := reader.QueryWithContext(ctx, query, newSource.Source.ID).Consistency(gocql.LocalQuorum).Scan(&count, &complete); err != nil || count != 1 || !complete {
			t.Fatal("v38 did not persist one complete native Insight observation on exact replay")
		}
		call(http.MethodDelete, insightSources+"/"+newSource.Source.ID, nil, nil, http.StatusOK)
		api.stop(t)
		api, base = startAPI(strings.TrimPrefix(base, "http://"))
		sendCutoverInsightObservation(t, ctx, base, newSource.Token, observation, http.StatusUnauthorized)
		call(http.MethodGet, listPath, nil, &sources, http.StatusOK)
		if len(sources) != 1 || sources[0].ID != newSource.Source.ID || sources[0].RevokedAt == nil {
			t.Fatal("v38 restart lost the revoked source audit record")
		}
		if err := reader.QueryWithContext(ctx, query, newSource.Source.ID).Consistency(gocql.LocalQuorum).Scan(&count, &complete); err != nil || count != 1 || !complete {
			t.Fatal("v38 restart or credential revocation lost the accepted Insight observation")
		}
		worker.stop(t)
		api.stop(t)
		if len(heartbeats()) != 0 {
			t.Fatal("v38 cutover runtime left heartbeat records")
		}
		t.Log("RECOMMISSION_CUTOVER_INSIGHT verified v38 scoped source issuance, accepted observation, idempotent replay, durable revocation and archived Run readback")

		reportControl("cutover-native-report-install")
		nativeOutput, err := catalogCommand(installScyllaCutoverNativeReport, adminPassword).CombinedOutput()
		var installedNative scylladb.MySQLScyllaCutoverNativeReportReceipt
		if err != nil || json.Unmarshal(nativeOutput, &installedNative) != nil || installedNative.VerifiedCutoverSHA256 != authorization ||
			installedNative.VerifiedInsightSHA256 != scyllaReverseReceiptDigest(insightOutput) || len(installedNative.Releases) != 13 || len(installedNative.Tables) != 13 ||
			installedNative.Releases[8].Release != installedInsight.Releases[8].Release || installedNative.Releases[12].Release.Version != 42 {
			t.Fatalf("v42 native report catalog did not attest the Run and MR catalogs: %v: %s", err, redact.Replace(string(nativeOutput)))
		}
		reportControl("cutover-native-report-verify")
		if verified, err := catalogCommand(verifyScyllaCutoverNativeReport, "").CombinedOutput(); err != nil || !bytes.Equal(verified, nativeOutput) {
			t.Fatalf("independent v42 native catalog receipt differs from its installation: %v: %s", err, redact.Replace(string(verified)))
		}
		reportControl("cutover-native-report-reopen")
		reject(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr), "catalog verification failed")
		env[len(env)-1] = scyllaCutoverBusinessDigest + "=" + scyllaReverseReceiptDigest(nativeOutput)
		familyOutput, err := planCommand(executionScyllaCutoverRunFamilyPlan, authorization).CombinedOutput()
		var familyPlan executionstorage.Audit
		if err != nil || json.Unmarshal(familyOutput, &familyPlan) != nil || familyPlan.Version != 42 || familyPlan.TargetVersion != 46 ||
			len(familyPlan.History) != 42 || len(familyPlan.Pending) != 4 || len(familyPlan.Attempts) != 0 ||
			!slices.Equal(familyPlan.History[:29], reportPlan.History) ||
			familyPlan.Pending[0].Filename != "043_execution_workflow_reference_fences.cql" ||
			familyPlan.Pending[3].Filename != "046_execution_run_family_handoff.cql" || len(heartbeats()) != 0 {
			t.Fatalf("expected a read-only v42 to v46 run family catalog plan, got %v: %s", err, redact.Replace(string(familyOutput)))
		}
		for i, release := range installedNative.Releases {
			if familyPlan.History[29+i] != release.Release {
				t.Fatal("run family catalog plan changed a verified cutover report migration")
			}
		}
		t.Log("RECOMMISSION_CUTOVER_RUN_FAMILY_PLAN verified exact v42 history and four pending releases with no heartbeat")
		api, base = startAPI(strings.TrimPrefix(base, "http://"))
		worker = startWorker()
		if !strings.Contains(worker.runningLog(t), "schema_version=42") || read(myScyllaFixtureRun).ID != myScyllaFixtureRun {
			t.Fatal("v42 runtime did not preserve the original imported Run")
		}
		census := func(projectID, address string) (string, error) {
			var observed string
			key := fmt.Sprintf("%s:%d", projectID, sha256.Sum256([]byte(address))[0]%8)
			query := "SELECT command_id FROM " + f.table("business_report_runs") + " WHERE scope=? AND entry_kind=1 AND command_id=?"
			err := reader.QueryWithContext(ctx, query, key, address).Consistency(gocql.LocalQuorum).Scan(&observed)
			return observed, err
		}
		var originalAddress string
		query = "SELECT command_id FROM " + f.table("mysql_run_aliases") + " WHERE run_id=?"
		if err := reader.QueryWithContext(ctx, query, myScyllaFixtureRun).Consistency(gocql.LocalQuorum).Scan(&originalAddress); err != nil || originalAddress == "" {
			t.Fatal("v42 did not retain the independent imported Run alias")
		}
		if _, err := census(myScyllaFixtureProject, originalAddress); !errors.Is(err, gocql.ErrNotFound) {
			t.Fatal("v42 counted the imported Run in the native census")
		}
		verifyNativeCensus := func(run domain.Run) {
			t.Helper()
			address, ok := strings.CutPrefix(run.ID, "run-sc-")
			if observed, err := census(run.ExecutionContext.ProjectID, address); !ok || err != nil || observed != address {
				t.Fatalf("v42 native census omitted Run %s: %v", run.ID, err)
			}
		}
		verifyNativeCensus(first)
		verifyNativeCensus(historical[len(historical)-1])
		runnerCmd = exec.CommandContext(ctx, os.Getenv(scyllaRecommissionRunnerFixtureBinaryEnv), "-server", base, "-name", "v29-cutover",
			"-state", runnerState, "-workspace", workspace, "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
		// Keep the normal bootstrap configuration on restart. Its one-time
		// code was consumed at initial registration; the saved session must resume.
		runnerCmd.Env = []string{"PATH=" + os.Getenv("PATH"), "AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + bind.Code}
		runner = startCutoverFixtureProcess(t, runnerCmd, reverseHandoffFixtureRedactor([]string{bind.Code}))
		awaitCutoverFixture(t, ctx, "Runner reconnected to the pinned v42 runtime", func() bool {
			runner.runningLog(t)
			var listed []domain.Runner
			call(http.MethodGet, "/api/runners?mine=1", nil, &listed, http.StatusOK)
			for _, item := range listed {
				if item.ID == runnerID && item.Status == domain.RunnerStatusOnline {
					return true
				}
			}
			return false
		})
		newRun := execute("cutover-v42-native-run")
		verifyNativeCensus(newRun)
		returned, err := connectReverseMySQL(ctx, "verify v42 report census", reverseMySQLReaderEnv, candidate.readerDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer returned.Close()
		candidateConfig := f.candidate
		candidateConfig.Administrator.Password = ""
		var authorizedCensus *scylladb.BusinessReportRunCatalogRepo
		var authorizedInsight *scylladb.BusinessInsightEvidenceRepo
		admitted, err := scylladb.OpenMySQLScyllaCutoverRuntime(ctx, candidateConfig, auditorRole, auditorPassword,
			cutoverFixtureAPIRole, apiPassword, f.sourceReader, returned, authorization, scyllaReverseReceiptDigest(nativeOutput), "api",
			func(startup context.Context, session *gocql.Session) (func(), error) {
				var err error
				authorizedCensus, err = scylladb.OpenBusinessReportRunCatalogRepo(startup, session, cfg.Keyspace)
				if err != nil {
					return nil, err
				}
				scopes, err := scylladb.OpenBusinessReportScopesRepo(startup, session, cfg.Keyspace)
				if err != nil {
					return nil, err
				}
				authorizedInsight, err = scylladb.OpenBusinessInsightEvidenceRepo(startup, session, cfg.Keyspace, scopes)
				return nil, err
			})
		if err != nil {
			t.Fatalf("v42 did not bind the authorized report census: %v", err)
		}
		defer admitted.Close()
		// MySQL admission requires its reader to be the only foreground session.
		// Exercise the fence before releasing this independent verifier's idle pool.
		assertRefusal(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr), "returned MySQL archive", heartbeats())
		if err := returned.Close(); err != nil {
			t.Fatalf("close the independent v42 returned MySQL reader: %v", err)
		}
		actor := projectstore.BusinessReportActor{UserID: identity.User.ID, LoginName: cutoverFixtureLogin, AllowlistedAdmin: true}
		liveCensus, err := authorizedCensus.ReadBusinessReportRunCatalog(ctx, domainID, actor, project)
		if err != nil || !slices.ContainsFunc(liveCensus.Runs, func(rev scylladb.BusinessReportRunRevision) bool {
			return rev.RunID == newRun.ID && rev.Status == "succeeded"
		}) {
			t.Fatalf("v42 scoped census omitted the live Runner result: %v", err)
		}
		liveCensus, err = authorizedCensus.ReadBusinessReportRunCatalog(ctx, "unclassified", actor, myScyllaFixtureProject)
		if err != nil || slices.ContainsFunc(liveCensus.Runs, func(rev scylladb.BusinessReportRunRevision) bool {
			return rev.RunID == myScyllaFixtureRun || rev.RunID == "run-sc-"+originalAddress
		}) {
			t.Fatalf("v42 scoped census did not isolate the historical Run: %v", err)
		}
		if !slices.ContainsFunc(liveCensus.Runs, func(rev scylladb.BusinessReportRunRevision) bool {
			return rev.RunID == historicalRunID && rev.Status == "succeeded"
		}) || len(liveCensus.ArchivedRuns) != 2 || !slices.ContainsFunc(liveCensus.ArchivedRuns, func(rev scylladb.BusinessReportRunRevision) bool {
			return rev.RunID == myScyllaFixtureRun && rev.Status == "succeeded"
		}) || slices.ContainsFunc(liveCensus.ArchivedRuns, func(rev scylladb.BusinessReportRunRevision) bool {
			return rev.RunID == "run-sc-"+originalAddress || rev.RunID == historicalRunID
		}) {
			t.Fatal("v42 did not keep the original Run and the same-project native Run in their verified cohorts")
		}
		if denied, err := authorizedCensus.ReadBusinessReportRunCatalog(ctx, domainID, actor, myScyllaFixtureProject); err == nil || len(denied.Runs)+len(denied.ArchivedRuns) != 0 {
			t.Fatal("v42 scoped census returned historical project data from another business domain")
		}
		t.Log("RECOMMISSION_CUTOVER_SCOPED_RUN_CENSUS verified authorized Run readback, original archive separation and denial outside the selected business domain")
		t.Log("RECOMMISSION_CUTOVER_ORIGINAL_RUNS verified original and native Run identities in one authorized project without counting the internal alias")
		const mixedDomainID = "cutover-insight-history"
		const viewerLogin = "cutover-mixed-report-viewer"
		adminSession := session
		session = nil
		var reportViewer struct{ User domain.User }
		viewerCookies := call(http.MethodPost, "/api/auth/register", map[string]string{
			"login": viewerLogin, "password": "isolated-cutover-report-viewer-passphrase",
		}, &reportViewer, http.StatusOK)
		viewerCookie := slices.IndexFunc(viewerCookies, func(cookie *http.Cookie) bool {
			return cookie.Name == "agentflow_user" && cookie.Value != "" && cookie.HttpOnly
		})
		if viewerCookie < 0 || reportViewer.User.ID <= 0 || reportViewer.User.ID == identity.User.ID {
			t.Fatal("v42 report viewer did not get an independent authenticated session")
		}
		session = adminSession
		call(http.MethodPut, "/api/business-domains?createOnly=true", domain.BusinessDomain{
			ID: mixedDomainID, Name: "Scoped original and live Insight", Active: true, ViewerIDs: []int64{reportViewer.User.ID},
		}, nil, http.StatusOK)
		call(http.MethodPut, "/api/projects/"+myScyllaFixtureProject+"/business-domain", map[string]string{
			"businessDomainId": mixedDomainID, "reason": "Verify both Insight cohorts in a read-only business scope",
		}, nil, http.StatusOK)
		viewer := projectstore.BusinessReportActor{UserID: reportViewer.User.ID, LoginName: viewerLogin}
		mixed, err := authorizedInsight.ReadBusinessInsightEvidence(ctx, mixedDomainID, domain.AnalyticsFilter{}, viewer)
		if err != nil || len(mixed.External) != 2 || !slices.Equal(mixed.Filter.ProjectIDs, []string{myScyllaFixtureProject}) {
			t.Fatalf("v42 report did not combine the archived and live Insight observations: %v", err)
		}
		original, uploaded := 0, 0
		for _, row := range mixed.External {
			switch {
			case row.SourceID == fixtureOriginalInsightSource && row.Value.ID == "handoff-record" && row.UserID == myScyllaFixtureUser:
				original++
			case row.SourceID == newSource.Source.ID && row.Value.ID == observation.ID && row.Value.ExternalExecutionID == observation.ExternalExecutionID:
				uploaded++
			}
		}
		if original != 1 || uploaded != 1 {
			t.Fatal("v42 report changed the original observation identity or counted a replay twice")
		}
		window, err := authorizedInsight.ReadBusinessInsightEvidence(ctx, mixedDomainID, domain.AnalyticsFilter{From: finished, To: finished}, viewer)
		if err != nil || len(window.External) != 1 || window.External[0].SourceID != newSource.Source.ID {
			t.Fatalf("v42 report did not apply the inclusive completion window across both cohorts: %v", err)
		}
		if denied, err := authorizedInsight.ReadBusinessInsightEvidence(ctx, domainID, domain.AnalyticsFilter{}, viewer); err == nil || len(denied.External) != 0 {
			t.Fatal("v42 report exposed Insight evidence outside the viewer's business domain")
		}
		admitted.Close()
		t.Log("RECOMMISSION_CUTOVER_MIXED_INSIGHT verified archived and live observations once, retained revoked source history and isolated viewer scope")
		session = viewerCookies[viewerCookie]
		reportPath := "/api/business-domain-report?businessDomainId=" + mixedDomainID
		assertReport := func() domain.BusinessDomainReport {
			t.Helper()
			var report domain.BusinessDomainReport
			call(http.MethodGet, reportPath, nil, &report, http.StatusOK)
			if len(report.Projects) != 1 || report.Projects[0].ProjectID != myScyllaFixtureProject ||
				report.Summary.MergedMRs != 1 || report.Summary.ExternalRuns != 2 || report.Summary.TotalRuns < 5 ||
				report.Summary.TotalTokens < 30 || len(report.Trend) == 0 {
				t.Fatalf("v42 aggregate omitted or double-counted a cohort: projects=%d merged=%d external=%d total=%d tokens=%d",
					len(report.Projects), report.Summary.MergedMRs, report.Summary.ExternalRuns, report.Summary.TotalRuns, report.Summary.TotalTokens)
			}
			return report
		}
		beforeRestart := assertReport()
		call(http.MethodGet, "/api/business-domain-report?businessDomainId="+domainID, nil, nil, http.StatusForbidden)
		api.stop(t)
		api, base = startAPI(strings.TrimPrefix(base, "http://"))
		afterRestart := assertReport()
		if beforeRestart.Summary.TotalRuns != afterRestart.Summary.TotalRuns || beforeRestart.Summary.TotalTokens != afterRestart.Summary.TotalTokens {
			t.Fatal("v42 API restart changed the verified aggregate")
		}
		t.Log("RECOMMISSION_CUTOVER_BUSINESS_REPORT verified authenticated HTTP aggregation, original merge and run counts, viewer isolation and restart")
		runner.stop(t)
		worker.stop(t)
		api.stop(t)
		if len(heartbeats()) != 0 {
			t.Fatal("v42 cutover runtime left heartbeat records")
		}
		t.Log("RECOMMISSION_CUTOVER_NATIVE_REPORT verified v42 MR catalogs, imported alias exclusion and native Run census backfill and live settlement")

		// The earlier catalog stages and processes have settled. Give the
		// family migration its own bounded context under the same test deadline.
		cancel()
		ctx, cancel = context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		reportControl("cutover-run-family-install")
		familyReceiptRaw, err := catalogCommand(installScyllaCutoverRunFamily, adminPassword).CombinedOutput()
		var installedFamily scylladb.MySQLScyllaCutoverRunFamilyReceipt
		if err != nil || json.Unmarshal(familyReceiptRaw, &installedFamily) != nil || installedFamily.VerifiedCutoverSHA256 != authorization ||
			installedFamily.VerifiedNativeReportSHA256 != scyllaReverseReceiptDigest(nativeOutput) ||
			len(installedFamily.Releases) != 17 || len(installedFamily.Tables) != 16 ||
			!slices.Equal(installedFamily.Releases[:13], installedNative.Releases) {
			t.Fatalf("v46 nested execution catalog did not preserve its verified report prefix: %v: %s", err, redact.Replace(string(familyReceiptRaw)))
		}
		for i, planned := range familyPlan.Pending {
			applied := installedFamily.Releases[13+i].Release
			if applied.Version != planned.Version || applied.Filename != planned.Filename || applied.SHA256 != planned.SHA256 || applied.Applied == "" {
				t.Fatal("v46 installed a release outside the verified upgrade plan")
			}
		}
		reportControl("cutover-run-family-verify")
		if verified, err := catalogCommand(verifyScyllaCutoverRunFamily, "").CombinedOutput(); err != nil || !bytes.Equal(verified, familyReceiptRaw) {
			t.Fatalf("independent v46 receipt differs from installation: %v: %s", err, redact.Replace(string(verified)))
		}
		reportControl("cutover-run-family-reopen")
		reject(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr), "catalog verification failed")
		familyReceiptDigest := scyllaReverseReceiptDigest(familyReceiptRaw)
		env[len(env)-1] = scyllaCutoverBusinessDigest + "=" + familyReceiptDigest
		api, base = startAPI(strings.TrimPrefix(base, "http://"))
		worker = startWorker()
		session = viewerCookies[viewerCookie]
		familyCatalogReport := assertReport()
		if familyCatalogReport.Summary.TotalRuns != afterRestart.Summary.TotalRuns || familyCatalogReport.Summary.TotalTokens != afterRestart.Summary.TotalTokens {
			t.Fatal("v46 report lost the verified v42 execution and Insight aggregates")
		}
		call(http.MethodGet, "/api/business-domain-report?businessDomainId="+domainID, nil, nil, http.StatusForbidden)
		session = adminSession
		if !strings.Contains(worker.runningLog(t), "schema_version=46") || read(myScyllaFixtureRun).ID != myScyllaFixtureRun {
			t.Fatal("v46 runtime did not preserve the original MySQL Run")
		}
		runnerCmd = exec.CommandContext(ctx, os.Getenv(scyllaRecommissionRunnerFixtureBinaryEnv), "-server", base, "-name", "v29-cutover",
			"-state", runnerState, "-workspace", workspace, "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
		runnerCmd.Env = []string{"PATH=" + os.Getenv("PATH"), "AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + bind.Code}
		runner = startCutoverFixtureProcess(t, runnerCmd, reverseHandoffFixtureRedactor([]string{bind.Code}))
		awaitCutoverFixture(t, ctx, "the original Runner reconnects to v46", func() bool {
			runner.runningLog(t)
			var listed []domain.Runner
			call(http.MethodGet, "/api/runners?mine=1", nil, &listed, http.StatusOK)
			return slices.ContainsFunc(listed, func(item domain.Runner) bool {
				return item.ID == runnerID && item.Status == domain.RunnerStatusOnline && item.SupportsFamilyTasks
			})
		})
		const parentFlow, parentKey = "cutover-family-root", "cutover-v46-family"
		call(http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: parentFlow, ProjectID: project,
			Name: "Cutover nested workflow", SandboxProfileID: sandbox,
			Nodes: []domain.WorkflowNode{{ID: "nested", Type: "sop", Name: "Run original workflow", SOPWorkflowID: workflow}}}, nil, http.StatusOK)
		call(http.MethodPost, "/api/workflows/"+parentFlow+"/publish", nil, nil, http.StatusOK)
		parent := dispatch(parentFlow, parentKey)
		var child domain.Run
		awaitCutoverFixture(t, ctx, "nested Runner output awaiting review", func() bool {
			worker.runningLog(t)
			runner.runningLog(t)
			root := read(parent.ID)
			if domain.TerminalRunStatus(root.Status) {
				t.Fatalf("nested root reached %s before review: %+v", root.Status, root.Nodes["nested"])
			}
			if node := root.Nodes["nested"]; node != nil && node.ChildRunID != "" {
				child = read(node.ChildRunID)
				return child.Nodes["gate"] != nil && child.Nodes["gate"].Status == "waiting_approval"
			}
			return false
		})
		if child.ExecutionContext.ParentRunID != parent.ID || child.ExecutionContext.WorkspaceRunID != parent.ID ||
			child.Nodes["proof"] == nil || !strings.Contains(child.Nodes["proof"].Output, proof) {
			t.Fatal("v46 child did not retain the original parent workspace and Runner result")
		}
		gate := child.Nodes["gate"]
		call(http.MethodPost, "/api/runs/"+child.ID+"/approve", domain.HumanDecision{NodeID: gate.NodeID, Context: "Reviewed nested cutover execution",
			Expected: &domain.NodeDecisionExpectation{Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}, nil, http.StatusOK)
		verifySettled(parentKey, parent.ID, "succeeded")
		finalParent, finalChild := read(parent.ID), read(child.ID)
		if finalParent.Nodes["nested"] == nil || finalParent.Nodes["nested"].ChildRunID != child.ID || finalChild.Status != "succeeded" ||
			finalChild.Nodes["gate"] == nil || finalChild.Nodes["gate"].Approval == nil ||
			finalChild.Nodes["gate"].Approval.UserID != identity.User.ID {
			t.Fatal("v46 terminal Run lost its nested attachment or approval evidence")
		}
		commonApprovalID := ""
		for _, artifact := range first.Artifacts {
			if artifact.NodeID == "gate" && artifact.Name == "decision" && artifact.ID != "" &&
				slices.ContainsFunc(second.Artifacts, func(other domain.Artifact) bool {
					return other.NodeID == "gate" && other.ID == artifact.ID && other.SHA256 == artifact.SHA256
				}) {
				commonApprovalID = artifact.ID
				break
			}
		}
		if commonApprovalID == "" {
			t.Fatal("ordinary approval fixture did not generate one shared artifact ID in two source Runs")
		}
		var observedTasks []domain.RunnerTask
		call(http.MethodGet, "/api/runners/tasks", nil, &observedTasks, http.StatusOK)
		ordinaryTasks := make(map[string]domain.RunnerTask)
		for _, task := range observedTasks {
			if task.RunID == first.ID || task.RunID == second.ID {
				ordinaryTasks[task.ID] = task
			}
		}
		if len(ordinaryTasks) != 4 {
			t.Fatal("source did not retain both original ordinary Shell and cleanup tasks")
		}
		combinedMaterialization := os.Getenv("MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_MATERIALIZATION") == "1"
		const sealedKey = "cutover-native-sealed-before-run"
		const deletedKey = "cutover-native-deleted-after-run"
		var deletedRunID string
		if combinedMaterialization {
			var denial struct{ Code string }
			call(http.MethodPost, "/api/runs/dispatch/"+sealedKey+"/seal?projectId="+project, nil, &denial, http.StatusGone)
			if denial.Code != "dispatch_key_sealed" {
				t.Fatal("native API did not reserve the original dispatch key without creating a Run")
			}
		}
		if combinedMaterialization && os.Getenv("MANTIS_EXECUTION_TEST_SCYLLA_DELETED_DISPATCH") == "1" {
			deleted := execute(deletedKey)
			deletedRunID = deleted.ID
			call(http.MethodGet, "/api/runners/tasks", nil, &observedTasks, http.StatusOK)
			for _, task := range observedTasks {
				if task.RunID == deletedRunID {
					ordinaryTasks[task.ID] = task
				}
			}
			if len(ordinaryTasks) != 6 {
				t.Fatal("source did not retain the deleted Run's original terminal Runner tasks")
			}
			returned, err := connectReverseMySQL(ctx, "verify v46 native deletion", reverseMySQLReaderEnv, candidate.readerDSN)
			if err != nil {
				t.Fatal(err)
			}
			var runs *scylladb.RunsRepo
			candidateConfig := f.candidate
			candidateConfig.Administrator.Password = ""
			runtime, err := scylladb.OpenMySQLScyllaCutoverRuntime(ctx, candidateConfig,
				auditorRole, auditorPassword, cutoverFixtureAPIRole, apiPassword, f.sourceReader, returned, authorization,
				familyReceiptDigest, "api", func(startup context.Context, conn *gocql.Session) (func(), error) {
					var err error
					runs, err = scylladb.OpenRunsRepo(startup, conn, cfg.Keyspace)
					return nil, err
				})
			closeErr := returned.Close()
			if err != nil {
				t.Fatalf("admit v46 Run repository for native deletion: %v", err)
			}
			defer runtime.Close()
			if closeErr != nil {
				t.Fatal(closeErr)
			}
			deleteErr := runs.DeleteRun(deletedRunID)
			_, replayErr := runs.RunForDispatch(project, deletedKey, "")
			runtime.Close()
			if deleteErr != nil || !errors.Is(replayErr, runstore.ErrRunDispatchDeleted) {
				t.Fatalf("native deletion did not retain the original dispatch refusal: %v, %v", deleteErr, replayErr)
			}
			t.Log("RECOMMISSION_CUTOVER_NATIVE_DELETION verified v46 admission, terminal deletion and original dispatch refusal")
		}
		runner.stop(t)
		worker.stop(t)
		api.stop(t)
		if len(heartbeats()) != 0 {
			t.Fatal("v46 cutover runtime left heartbeat records")
		}
		reportControl("cutover-run-family-freeze")
		verifyFamilyCensus := catalogCommand(verifyScyllaCutoverRunFamily, "")
		verifyFamilyCensus.Env = append(verifyFamilyCensus.Env, scyllaCutoverBusinessDigest+"="+scyllaReverseReceiptDigest(nativeOutput))
		if verified, err := verifyFamilyCensus.CombinedOutput(); err != nil || !bytes.Equal(verified, familyReceiptRaw) {
			t.Fatalf("independent v46 census changed after a settled family: %v: %s", err, redact.Replace(string(verified)))
		}
		t.Log("RECOMMISSION_CUTOVER_RUN_FAMILY_RUNTIME verified v46 install, independent receipt, original Runner, nested approval and cleanup")
		familyReturnPlan := func(digest string) *exec.Cmd {
			cmd := catalogCommand(planScyllaCutoverExecutionReturn, "")
			cmd.Env = append(cmd.Env, scyllaCutoverBusinessDigest+"="+scyllaReverseReceiptDigest(nativeOutput), scyllaCutoverFamilyReturnDigest+"="+digest)
			return cmd
		}
		reject(familyReturnPlan(strings.Repeat("0", 64)), "independently verified v46 receipt")
		plan, err := familyReturnPlan(scyllaReverseReceiptDigest(familyReceiptRaw)).CombinedOutput()
		var prepared scylladb.MySQLScyllaCutoverFamilyReturnPlan
		if err != nil || json.Unmarshal(plan, &prepared) != nil || prepared.CatalogVersion != 46 || prepared.RootRuns != 1 || prepared.ChildRuns != 1 ||
			prepared.SealedUnpublishedAttempts != 0 || prepared.VerifiedFamilySHA256 != scyllaReverseReceiptDigest(familyReceiptRaw) ||
			len(prepared.NativeSnapshotSHA256) != 64 || len(prepared.DependencySHA256) != 64 ||
			len(prepared.OrdinaryDependencySHA256) != 64 || prepared.NativeRows <= 2 {
			t.Fatalf("v46 offline family return preflight did not bind the original root and child: %v: %s", err, redact.Replace(string(plan)))
		}
		if replay, err := familyReturnPlan(scyllaReverseReceiptDigest(familyReceiptRaw)).CombinedOutput(); err != nil || !bytes.Equal(replay, plan) {
			t.Fatalf("v46 offline family return readback changed: %v: %s", err, redact.Replace(string(replay)))
		}
		t.Log("RECOMMISSION_CUTOVER_FAMILY_RETURN_PLAN verified read-only v46 snapshot, original Runner release, exact lineage and replay")
		archivePath := filepath.Join(t.TempDir(), "v46-family.json")
		planDigest := scyllaReverseReceiptDigest(plan)
		archiveCommand := catalogCommand(archiveScyllaCutoverExecutionReturn, "")
		archiveCommand.Env = append(archiveCommand.Env, scyllaCutoverBusinessDigest+"="+scyllaReverseReceiptDigest(nativeOutput),
			scyllaCutoverFamilyReturnDigest+"="+scyllaReverseReceiptDigest(familyReceiptRaw), scyllaCutoverFamilyPlanDigest+"="+planDigest,
			scyllaCutoverFamilyArchivePath+"="+archivePath)
		archived, err := archiveCommand.CombinedOutput()
		var archiveReceipt scyllaCutoverFamilyArchiveReceipt
		if err != nil || json.Unmarshal(archived, &archiveReceipt) != nil || archiveReceipt.PlanSHA256 != planDigest ||
			archiveReceipt.NativeSHA256 != prepared.NativeSnapshotSHA256 || archiveReceipt.NativeRows != prepared.NativeRows || len(archiveReceipt.ArchiveSHA256) != 64 {
			t.Fatalf("v46 archive did not preserve the verified family snapshot: %v: %s", err, redact.Replace(string(archived)))
		}
		verifyArchive := exec.CommandContext(ctx, f.cli.binary, "-db-driver=scylladb", "-db-action="+verifyScyllaCutoverFamilyArchive)
		verifyArchive.Dir = filepath.Dir(archivePath)
		verifyArchive.Env = []string{"PATH=" + os.Getenv("PATH"), scyllaCutoverFamilyArchivePath + "=" + archivePath, scyllaCutoverFamilyPlanDigest + "=" + planDigest}
		if verified, err := verifyArchive.CombinedOutput(); err != nil || !bytes.Equal(verified, archived) {
			t.Fatalf("offline v46 archive verification requires no source credentials and must reproduce the same receipt: %v: %s", err, redact.Replace(string(verified)))
		}
		t.Log("RECOMMISSION_CUTOVER_FAMILY_RETURN_ARCHIVE verified private native archive and independent offline readback")
		mysqlCommand := func(action, archiveSHA string) *exec.Cmd {
			cmd := exec.CommandContext(ctx, f.cli.binary, "-db-driver=scylladb", "-db-action="+action)
			cmd.Dir = filepath.Dir(archivePath)
			cmd.Env = []string{"PATH=" + os.Getenv("PATH"), scyllaCutoverFamilyArchivePath + "=" + archivePath,
				scyllaCutoverFamilyPlanDigest + "=" + planDigest, scyllaCutoverFamilyArchiveDigest + "=" + archiveSHA}
			return cmd
		}
		if changed, err := mysqlCommand(planScyllaCutoverFamilyMySQL, strings.Repeat("0", 64)).CombinedOutput(); err == nil || !strings.Contains(string(changed), "verified archive file digest") {
			t.Fatal("v46 MySQL projection accepted a different archive digest")
		}
		mysqlPlan, err := mysqlCommand(planScyllaCutoverFamilyMySQL, archiveReceipt.ArchiveSHA256).CombinedOutput()
		var mysqlProjection scylladb.MySQLScyllaCutoverFamilyProjectionReceipt
		if err != nil || json.Unmarshal(mysqlPlan, &mysqlProjection) != nil || mysqlProjection.NativeSnapshotSHA256 != prepared.NativeSnapshotSHA256 ||
			mysqlProjection.DependencySHA256 != prepared.DependencySHA256 ||
			len(mysqlProjection.RowsSHA256) != 64 || len(mysqlProjection.AttemptsSHA256) != 64 || mysqlProjection.Relations["runs"] != 2 ||
			mysqlProjection.Relations["run_dispatch_keys"] != 1 || mysqlProjection.Relations["run_nodes"] < 3 ||
			mysqlProjection.Relations["run_events"] == 0 || mysqlProjection.Relations["run_artifact_blobs"] == 0 ||
			len(mysqlProjection.RunnerHistorySHA256) != 64 || len(mysqlProjection.RunnerReceiptsSHA256) != 64 ||
			mysqlProjection.RunnerReceipts < 1 || mysqlProjection.RunnerRelations["runner_tasks"] != 2 ||
			mysqlProjection.RunnerRelations["runner_task_events"] < 1 || !slices.Contains(mysqlProjection.ApproverAccounts, identity.User.ID) {
			t.Fatalf("v46 typed MySQL projection lost the approved native family: %v: %s", err, redact.Replace(string(mysqlPlan)))
		}
		if replay, err := mysqlCommand(planScyllaCutoverFamilyMySQL, archiveReceipt.ArchiveSHA256).CombinedOutput(); err != nil || !bytes.Equal(replay, mysqlPlan) {
			t.Fatalf("offline v46 typed MySQL projection changed on replay: %v", err)
		}
		t.Log("RECOMMISSION_CUTOVER_FAMILY_MYSQL_PROJECTION verified typed root and child rows, dispatch, approval, artifacts and exact replay")
		t.Log("RECOMMISSION_CUTOVER_FAMILY_RUNNER_HISTORY verified original terminal Runner task, workspace cleanup and sparse events")
		ordinaryCommand := func() *exec.Cmd {
			return mysqlCommand(planScyllaCutoverOrdinaryMySQL, archiveReceipt.ArchiveSHA256)
		}
		ordinaryRaw, err := ordinaryCommand().CombinedOutput()
		var ordinary scylladb.MySQLScyllaCutoverOrdinaryProjectionReceipt
		if err != nil || json.Unmarshal(ordinaryRaw, &ordinary) != nil || ordinary.PlanSHA256 != planDigest ||
			ordinary.ArchiveSHA256 != archiveReceipt.ArchiveSHA256 || ordinary.NativeSnapshotSHA256 != prepared.NativeSnapshotSHA256 ||
			ordinary.ImportedCommands < 1 || ordinary.FamilyCommands != prepared.RootRuns ||
			ordinary.Relations["runs"] < 2 || ordinary.Relations["run_dispatch_keys"] != ordinary.Relations["runs"]+ordinary.ProjectedSeals+ordinary.ProjectedDeletions ||
			ordinary.Relations["run_artifact_blobs"] < 2 || len(ordinary.RowsSHA256) != 64 ||
			ordinary.WorkflowRevisions < 1 || ordinary.InlineWorkflowRuns < 1 || len(ordinary.WorkflowsSHA256) != 64 ||
			len(ordinary.RunnerRowsSHA256) != 64 || ordinary.RunnerRelations["runner_tasks"] < len(ordinaryTasks) ||
			ordinary.RunnerRelations["runner_task_events"] < 2 || ordinary.Relations["run_logs"] < 2 {
			t.Logf("Ordinary projection counts imported=%d family=%d runs=%d dispatch=%d blobs=%d tasks=%d events=%d logs=%d",
				ordinary.ImportedCommands, ordinary.FamilyCommands, ordinary.Relations["runs"], ordinary.Relations["run_dispatch_keys"],
				ordinary.Relations["run_artifact_blobs"], ordinary.RunnerRelations["runner_tasks"], ordinary.RunnerRelations["runner_task_events"], ordinary.Relations["run_logs"])
			t.Fatalf("v46 ordinary native Run projection differs from the original archived executions: %v: %s", err, redact.Replace(string(ordinaryRaw)))
		}
		if replay, err := ordinaryCommand().CombinedOutput(); err != nil || !bytes.Equal(replay, ordinaryRaw) {
			t.Fatalf("v46 ordinary native Run projection changed after offline replay: %v", err)
		}
		if combinedMaterialization && (len(prepared.OrdinarySealClocksSHA256) != 64 || ordinary.ProjectedSeals == 0 || ordinary.ProjectedSeals != ordinary.SealedCommands) {
			t.Fatal("combined native archive did not bind its sealed dispatch keys and source clocks")
		}
		if deletedRunID != "" && (ordinary.DeletedCommands != 1 || ordinary.ProjectedDeletions != 1) {
			t.Fatal("combined native archive did not preserve its one deleted dispatch")
		}
		if err := visitApprovedScyllaFamilyArchive(archivePath, planDigest, archiveReceipt.ArchiveSHA256,
			func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
				projection, err := archive.ProjectMySQLOrdinaryRows(planDigest, archiveReceipt.ArchiveSHA256)
				if err != nil {
					return err
				}
				var present = make(map[string]bool)
				var legacyScope *domain.TelemetryContext
				var sealedDispatch bool
				var deletedDispatch bool
				for _, row := range projection.Rows {
					if row.Table == "run_dispatch_keys" && row.Values[slices.Index(row.Columns, "dispatch_key")] == sealedKey {
						created, ok := row.Values[slices.Index(row.Columns, "created_at")].(time.Time)
						if row.Values[slices.Index(row.Columns, "run_id")] != "" || !ok || created.IsZero() {
							return errors.New("ordinary MySQL projection changed the original sealed dispatch key or source clock")
						}
						sealedDispatch = true
					}
					if row.Table == "run_dispatch_keys" && row.Values[slices.Index(row.Columns, "dispatch_key")] == deletedKey {
						if row.Values[slices.Index(row.Columns, "run_id")] != deletedRunID {
							return errors.New("ordinary MySQL projection changed the original deleted Run ID")
						}
						deletedDispatch = true
					}
					if row.Table == "runs" {
						column := slices.Index(row.Columns, "id")
						if column < 0 {
							return errors.New("ordinary Run projection has no identity column")
						}
						id, ok := row.Values[column].(string)
						if !ok || present[id] {
							return errors.New("ordinary Run projection repeats or loses an identity")
						}
						present[id] = true
						if id == historicalRunID {
							scopeColumn := slices.Index(row.Columns, "execution_context")
							if scopeColumn < 0 {
								return errors.New("ordinary Run projection has no execution context column")
							}
							var scope domain.TelemetryContext
							if err := json.Unmarshal(row.Values[scopeColumn].(json.RawMessage), &scope); err != nil {
								return err
							}
							legacyScope = &scope
						}
					}
				}
				if combinedMaterialization && !sealedDispatch {
					return errors.New("ordinary MySQL projection lost the original native dispatch seal")
				}
				if deletedRunID != "" && (!deletedDispatch || present[deletedRunID] || !slices.Contains(projection.DeletedRunIDs, deletedRunID)) {
					return errors.New("ordinary MySQL projection lost the deleted dispatch or recreated the deleted Run")
				}
				if !present[first.ID] || !present[second.ID] || !present[historicalRunID] || present[parent.ID] || present[child.ID] {
					return errors.New("ordinary Run projection changed the boundary between original ordinary and family runs")
				}
				if legacyScope == nil || legacyScope.RunID != historicalRunID ||
					legacyScope.WorkflowID != "" || legacyScope.WorkflowVersion != 0 ||
					historical[0].ExecutionContext.WorkflowID != "" || historical[0].ExecutionContext.WorkflowVersion != 0 {
					return errors.New("ordinary MySQL projection changed the pre-v29 native Run workflow context")
				}
				if present[myScyllaFixtureRun] || present["run-sc-"+originalAddress] {
					return errors.New("ordinary Run projection duplicated historically imported SQL data")
				}
				approvals := make(map[string]bool)
				for _, row := range projection.Rows {
					if row.Table == "run_artifacts" && row.Values[slices.Index(row.Columns, "id")] == commonApprovalID {
						approvals[row.Values[slices.Index(row.Columns, "run_id")].(string)] = true
					}
				}
				if !approvals[first.ID] || !approvals[second.ID] {
					return errors.New("ordinary MySQL projection lost an approval artifact with a Run-scoped identifier")
				}
				return checkCutoverOrdinaryRunnerProjection(projection, ordinaryTasks, proof)
			}); err != nil {
			t.Fatalf("v46 ordinary native Run identity proof failed: %v", err)
		}
		t.Log("RECOMMISSION_CUTOVER_ORDINARY_MYSQL_RUNNER_HISTORY verified original Runner tasks, sparse events and Shell logs")
		t.Log("RECOMMISSION_CUTOVER_ORDINARY_MYSQL_PROJECTION verified settled ordinary rows, dispatches and artifacts apart from imported aliases and family roots")
		if changed, err := mysqlCommand(planScyllaCutoverExecutionMySQL, strings.Repeat("0", 64)).CombinedOutput(); err == nil || !bytes.Contains(changed, []byte("verified archive file digest")) {
			t.Fatal("v46 combined MySQL projection accepted a different archive")
		}
		mixedPlan, err := mysqlCommand(planScyllaCutoverExecutionMySQL, archiveReceipt.ArchiveSHA256).CombinedOutput()
		var combinedProjection scylladb.MySQLScyllaCutoverExecutionProjectionReceipt
		if err != nil || json.Unmarshal(mixedPlan, &combinedProjection) != nil || combinedProjection.PlanSHA256 != planDigest ||
			combinedProjection.ArchiveSHA256 != archiveReceipt.ArchiveSHA256 || combinedProjection.NativeSnapshotSHA256 != prepared.NativeSnapshotSHA256 ||
			combinedProjection.FamilyProjectionSHA256 != scyllaReverseReceiptDigest(mysqlPlan) || combinedProjection.Ordinary.RowsSHA256 != ordinary.RowsSHA256 ||
			combinedProjection.Relations["runs"] != ordinary.Relations["runs"]+mysqlProjection.Relations["runs"] ||
			combinedProjection.Relations["runner_tasks"] != ordinary.RunnerRelations["runner_tasks"]+mysqlProjection.RunnerRelations["runner_tasks"] ||
			combinedProjection.Relations[executionstorage.ScyllaMySQLFamilyReturnLineageTable] != 1 || len(combinedProjection.RowsSHA256) != 64 ||
			len(combinedProjection.DependencySHA256) != 64 || len(combinedProjection.WorkflowsSHA256) != 64 {
			t.Fatalf("v46 combined MySQL projection lost the exact ordinary and family identities: %v: %s", err, redact.Replace(string(mixedPlan)))
		}
		if again, err := mysqlCommand(planScyllaCutoverExecutionMySQL, archiveReceipt.ArchiveSHA256).CombinedOutput(); err != nil || !bytes.Equal(again, mixedPlan) {
			t.Fatalf("v46 combined MySQL projection changed on replay: %v", err)
		}
		t.Log("RECOMMISSION_CUTOVER_EXECUTION_MYSQL_PROJECTION verified ordinary and family rows and one exact authority inventory")
		var target reverseCandidateFixture
		var authorityDigest, mixedAuthorityDigest string
		if dsn := os.Getenv(scyllaFamilyArchiveMySQLFixtureDSN); dsn != "" {
			target, authorityDigest, mixedAuthorityDigest = testScyllaFamilyArchiveMySQLAuthority(t, f.cli.binary, dsn, candidate.binding.ServerUUID, archivePath,
				archiveReceipt, prepared.DependencySHA256)
		}
		fenceCommand := func(action, password, projection, fence string) *exec.Cmd {
			cmd := catalogCommand(action, password)
			cmd.Env = append(cmd.Env, scyllaCutoverBusinessDigest+"="+scyllaReverseReceiptDigest(nativeOutput),
				scyllaCutoverFamilyReturnDigest+"="+scyllaReverseReceiptDigest(familyReceiptRaw),
				scyllaCutoverFamilyArchivePath+"="+archivePath, scyllaCutoverFamilyPlanDigest+"="+planDigest,
				scyllaCutoverFamilyArchiveDigest+"="+archiveReceipt.ArchiveSHA256,
				scyllaCutoverFamilyProjectionDigest+"="+projection, scyllaCutoverFamilyFenceDigest+"="+fence)
			return cmd
		}
		familyProjectionDigest := scyllaReverseReceiptDigest(mysqlPlan)
		projectionDigest, projectionScope := familyProjectionDigest, ""
		expectedRows := mysqlProjection
		if combinedMaterialization {
			if mixedAuthorityDigest == "" {
				t.Fatal("combined return fixture requires isolated target MySQL authority")
			}
			authorityDigest = mixedAuthorityDigest
			projectionDigest = scyllaReverseReceiptDigest(mixedPlan)
			projectionScope = combinedProjection.Kind
			expectedRows.Relations, expectedRows.RunnerRelations = combinedProjection.Relations, combinedProjection.Relations
			t.Logf("Combined return inventory unsettled=%d deferred=%d sealed=%d deleted=%d abandoned=%d",
				ordinary.UnsettledCommands, ordinary.RunnerDeferredRuns, ordinary.SealedCommands, ordinary.DeletedCommands, ordinary.AbandonedCommands)
		}
		reportControl("cutover-run-family-return-seal")
		reject(fenceCommand(sealScyllaCutoverFamilyReturn, adminPassword, strings.Repeat("0", 64), ""), "source fence differs")
		sealed, err := fenceCommand(sealScyllaCutoverFamilyReturn, adminPassword, projectionDigest, "").CombinedOutput()
		var fence scylladb.MySQLScyllaCutoverFamilyFenceReceipt
		if err != nil || json.Unmarshal(sealed, &fence) != nil || fence.Kind != "scylladb-mysql-cutover-family-source-fence" ||
			fence.Plan != prepared || fence.PlanSHA256 != planDigest || fence.ArchiveSHA256 != archiveReceipt.ArchiveSHA256 ||
			fence.ProjectionSHA256 != projectionDigest || fence.ProjectionScope != projectionScope || len(fence.SourceIdentitySHA256) != 64 || fence.SealedAt.IsZero() {
			t.Fatalf("v46 source fence did not seal the exact reviewed return: %v: %s", err, redact.Replace(string(sealed)))
		}
		if replay, err := fenceCommand(sealScyllaCutoverFamilyReturn, adminPassword, projectionDigest, "").CombinedOutput(); err != nil || !bytes.Equal(replay, sealed) {
			t.Fatalf("v46 source fence writer replay changed: %v: %s", err, redact.Replace(string(replay)))
		}
		reportControl("cutover-run-family-return-verify")
		reject(fenceCommand(verifyScyllaCutoverFamilyFence, "", projectionDigest, strings.Repeat("0", 64)), "source fence differs")
		fenceDigest := scyllaReverseReceiptDigest(sealed)
		if verified, err := fenceCommand(verifyScyllaCutoverFamilyFence, "", projectionDigest, fenceDigest).CombinedOutput(); err != nil || !bytes.Equal(verified, sealed) {
			t.Fatalf("read-only auditor did not independently verify the permanent v46 source fence: %v: %s", err, redact.Replace(string(verified)))
		}
		if combinedMaterialization {
			reject(fenceCommand(verifyScyllaCutoverFamilyFence, "", familyProjectionDigest, fenceDigest), "source fence differs")
		}
		reject(command("api", cutoverFixtureAPIRole, apiPassword, authorization, addr), "closed by its family return source fence")
		reject(command("worker", cutoverFixtureWorkerRole, workerPassword, authorization, addr), "closed by its family return source fence")
		t.Log("RECOMMISSION_CUTOVER_FAMILY_SOURCE_FENCE verified permanent source seal, independent receipt and runtime refusal")
		if authorityDigest != "" {
			cancel()
			ctx, cancel = context.WithTimeout(t.Context(), 7*time.Minute)
			defer cancel()
			stageCommand := func(action, stageSHA, appliedSHA string) *exec.Cmd {
				cmd := fenceCommand(action, "", projectionDigest, fenceDigest)
				cmd.Args = append(cmd.Args, "-db-reverse-candidate-server-uuid="+target.binding.ServerUUID,
					"-db-reverse-candidate-database="+target.binding.Database, "-db-reverse-candidate-writer-account="+target.binding.WriterAccount,
					"-db-reverse-candidate-reader-account="+target.binding.ReaderAccount)
				cmd.Env = append(cmd.Env, scyllaCutoverFamilyAuthorityDigest+"="+authorityDigest,
					scyllaCutoverFamilyStageDigest+"="+stageSHA, scyllaCutoverFamilyAppliedDigest+"="+appliedSHA)
				if os.Getenv(scyllaPreservePredecessorFixtureEnv) == "1" {
					cmd.Env = append(cmd.Env, scyllaCutoverPreservePredecessor+"=1")
				}
				if isScyllaCutoverFamilyMySQLReaderAction(action) {
					cmd.Env = append(cmd.Env, scyllaCutoverFamilyTargetReaderEnv+"="+target.readerDSN)
				} else {
					cmd.Env = append(cmd.Env, scyllaCutoverFamilyTargetWriterEnv+"="+target.writerDSN)
				}
				return cmd
			}
			var startCombinedRuntime func(string, string, string)
			if os.Getenv(scyllaCombinedProcessFixtureEnv) == "1" {
				binding := scyllaMySQLFamilyRuntimeSourceBinding{ArchivePath: archivePath, PlanSHA256: planDigest,
					ArchiveSHA256: archiveReceipt.ArchiveSHA256, ProjectionSHA256: projectionDigest, CutoverSHA256: authorization,
					NativeReportSHA256: scyllaReverseReceiptDigest(nativeOutput), FamilySHA256: familyReceiptDigest,
					AuditorRole: auditorRole, SourceAPIRole: cutoverFixtureAPIRole}
				startCombinedRuntime = func(stageSHA, appliedSHA, historySHA string) {
					cancel()
					var endRuntime context.CancelFunc
					ctx, endRuntime = context.WithTimeout(t.Context(), 4*time.Minute)
					defer endRuntime()
					f.testScyllaCombinedRuntimeProcesses(t, ctx, target, stageCommand, stageSHA, appliedSHA, historySHA,
						binding, fenceDigest, candidate.readerDSN, auditorPassword, parent.ID, child.ID)
				}
			}
			testScyllaCutoverFamilyStageCommands(t, target, stageCommand, fenceDigest, archiveReceipt.ArchiveSHA256, expectedRows,
				candidate.readerDSN, historicalRunID, startCombinedRuntime)
			if combinedMaterialization && startCombinedRuntime == nil {
				t.Log("RECOMMISSION_CUTOVER_EXECUTION_MYSQL_ROWS verified combined physical ordinary and family rows, repository readback and rollback")
			}
		}
	}
}

type cutoverInsightAcknowledgement struct {
	ID       string `json:"id"`
	SourceID string `json:"sourceId"`
	Status   string `json:"status"`
}

func sendCutoverInsightObservation(t *testing.T, ctx context.Context, base, token string, observation domain.InsightExecution, status int) cutoverInsightAcknowledgement {
	t.Helper()
	var result cutoverInsightAcknowledgement
	raw, err := json.Marshal(observation)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/insights/v1/ingest", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("v38 Insight ingest transport: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != status {
		t.Fatalf("v38 Insight ingest returned %d, want %d", resp.StatusCode, status)
	}
	if status < http.StatusBadRequest {
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
			t.Fatal("could not decode the v38 Insight acknowledgement")
		}
	}
	return result
}

func checkCutoverOrdinaryRunnerProjection(projection scylladb.MySQLScyllaCutoverOrdinaryProjection, original map[string]domain.RunnerTask, proof string) error {
	projected, events, shellLogs := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, row := range projection.RunnerRows {
		switch row.Table {
		case "runner_tasks":
			id := row.Values[slices.Index(row.Columns, "id")].(string)
			task, known := original[id]
			if !known {
				continue
			}
			var payload struct{ RunID, NodeID string }
			body := row.Values[slices.Index(row.Columns, "payload")].(json.RawMessage)
			if json.Unmarshal(body, &payload) != nil || payload.RunID != task.RunID || payload.NodeID != task.NodeID ||
				row.Values[slices.Index(row.Columns, "runner_id")] != task.RunnerID || row.Values[slices.Index(row.Columns, "status")] != task.Status ||
				row.Values[slices.Index(row.Columns, "attempt")] != int64(task.Attempt) || row.Values[slices.Index(row.Columns, "lease_until")] != nil {
				return errors.New("ordinary MySQL Runner task changed its authenticated source identity or terminal state")
			}
			projected[id] = true
		case "runner_task_events":
			taskID := row.Values[slices.Index(row.Columns, "task_id")].(string)
			events[taskID] = true
		}
	}
	for _, row := range projection.Rows {
		if row.Table != "run_logs" {
			continue
		}
		var log domain.LogRecord
		body := row.Values[slices.Index(row.Columns, "payload")].(json.RawMessage)
		if err := json.Unmarshal(body, &log); err != nil {
			return err
		}
		taskID, _, _ := strings.Cut(log.ID, "/")
		if task, ok := original[taskID]; ok && task.RunID == log.Context.RunID && task.NodeID == log.Context.NodeID && strings.Contains(log.Body, proof) {
			shellLogs[taskID] = true
		}
	}
	for id, task := range original {
		deleted := slices.Contains(projection.DeletedRunIDs, task.RunID)
		if !projected[id] || task.NodeID != "" && (!events[id] || (!deleted && !shellLogs[id]) || (deleted && shellLogs[id])) {
			return errors.New("ordinary MySQL projection lost a source Runner task, Shell event or scoped log")
		}
	}
	return nil
}

type cutoverFixtureProcess struct {
	cmd    *exec.Cmd
	done   chan struct{}
	err    error
	log    string
	redact *strings.Replacer
}

func startCutoverFixtureProcess(t *testing.T, cmd *exec.Cmd, redact *strings.Replacer) *cutoverFixtureProcess {
	t.Helper()
	path := filepath.Join(t.TempDir(), "process.log")
	logFile, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	p := &cutoverFixtureProcess{cmd: cmd, done: make(chan struct{}), log: path, redact: redact}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Kill()
			<-p.done
		}
		if t.Failed() {
			body, _ := os.ReadFile(p.log)
			sanitized := p.redact.Replace(string(body))
			const tailLimit = 2048
			if len(sanitized) > tailLimit {
				sanitized = sanitized[len(sanitized)-tailLimit:]
			}
			t.Logf("cutover fixture %s diagnostics: %s", filepath.Base(p.cmd.Path), sanitized)
		}
	})
	return p
}

func (p *cutoverFixtureProcess) runningLog(t *testing.T) string {
	t.Helper()
	log, _ := os.ReadFile(p.log)
	select {
	case <-p.done:
		t.Fatalf("cutover fixture process exited: %v: %s", p.err, p.redact.Replace(string(log)))
	default:
	}
	return string(log)
}

func (p *cutoverFixtureProcess) stop(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
		if p.err != nil {
			log, _ := os.ReadFile(p.log)
			t.Fatalf("cutover fixture process shutdown: %v: %s", p.err, p.redact.Replace(string(log)))
		}
	case <-time.After(12 * time.Second):
		t.Fatal("cutover fixture process failed to stop on SIGTERM")
	}
}

func awaitCutoverFixture(t *testing.T, ctx context.Context, label string, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("cutover fixture timed out waiting for %s", label)
		case <-tick.C:
		}
	}
}
