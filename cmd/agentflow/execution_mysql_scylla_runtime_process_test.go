// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/go-sql-driver/mysql"
)

const scyllaRuntimeRunnerFixtureEnv = scyllaMigrationFixturePrefix + "RUNTIME_RUNNER_BINARY"
const scyllaRuntimeTLSCAFixtureEnv = scyllaMigrationFixturePrefix + "RUNTIME_TLS_CA_FILE"

type scyllaMySQLRuntimeWorkloadFixture struct {
	runnerBinary, caFile, tlsIdentity, apiDSN, workerDSN string
}

func (f mysqlScyllaHandoffFixture) prepareScyllaMySQLRuntimeWorkload(t *testing.T, c reverseCandidateFixture, api, worker, runnerBinary string) scyllaMySQLRuntimeWorkloadFixture {
	t.Helper()
	cfg, err := mysql.ParseDSN(c.runtimeDSN)
	if err != nil {
		t.Fatal("invalid isolated MySQL fixture DSN")
	}
	result := scyllaMySQLRuntimeWorkloadFixture{runnerBinary: runnerBinary, caFile: os.Getenv(scyllaRuntimeTLSCAFixtureEnv)}
	ca, err := os.ReadFile(result.caFile)
	if err != nil {
		t.Fatal("SQL 065 process fixture requires its generated MySQL candidate CA")
	}
	tlsID, err := executionstorage.ScyllaMySQLRuntimeTLSIdentity(cfg.FormatDSN(), ca)
	if err != nil {
		t.Fatal(err)
	}
	result.tlsIdentity = tlsID
	c.exec(t, "SET GLOBAL super_read_only=OFF")
	c.exec(t, "SET GLOBAL read_only=OFF")
	makeDSN := func(account string) string {
		user, _, _ := strings.Cut(strings.ReplaceAll(account, "'", ""), "@")
		cfg.User, cfg.Passwd = user, rand.Text()
		c.exec(t, "ALTER USER "+account+" IDENTIFIED BY '"+cfg.Passwd+"' REQUIRE SSL ACCOUNT LOCK")
		return cfg.FormatDSN()
	}
	result.apiDSN, result.workerDSN = makeDSN(api), makeDSN(worker)
	c.exec(t, "SET GLOBAL super_read_only=ON")
	return result
}

func (f mysqlScyllaHandoffFixture) testScyllaMySQLRuntimeWorkload(t *testing.T, c reverseCandidateFixture, reader, apiAccount, workerAccount string,
	workload scyllaMySQLRuntimeWorkloadFixture, authority executionstorage.ScyllaMySQLRuntimeAuthority, authoritySHA string, grantArgs []string,
	audit, plan func(bool, string) ([]byte, error), restore scyllaRuntimeRestoreFixtureCommand,
) {
	markSQL065FixturePhase(t, "runtime-startup-probes")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	binding := authority.Binding
	settings := new(recoveryFlags)
	flags := flag.NewFlagSet("fixture-recovery", flag.ContinueOnError)
	settings.register(flags)
	if err := flags.Parse(grantArgs); err != nil {
		t.Fatal(err)
	}
	public, err := hex.DecodeString(settings.public)
	if err != nil {
		t.Fatal(err)
	}
	settings.scope.ProjectID, settings.scope.ResponsibleUserID = binding.Source.ProjectID, settings.scope.RunnerOwnerID
	source := scyllaMySQLRuntimeSourceBinding{
		Handoff: f.intent,
		Return: executionstorage.ScyllaMySQLReturnIntent{
			Stage:               executionstorage.ScyllaMySQLReverseCandidateIntent{Candidate: c.binding, Source: binding.Source},
			VerifiedStageSHA256: binding.VerifiedStageSHA256, VerifiedReconciliationSHA256: binding.VerifiedReconciliationSHA256,
			OperatorAccount: binding.OperatorAccount, RuntimeAccount: binding.RuntimeAccount, ScyllaAuditor: binding.ScyllaAuditor,
		},
		Registration: scylladb.RecoveryRegistration{Scope: settings.scope, SessionSHA256: domain.RecoverySession(public)},
	}
	dir := t.TempDir()
	raw, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	sourcePath := filepath.Join(dir, "source.json")
	if err := os.WriteFile(sourcePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	env := f.environment(f.cli.source)
	sessionSecret := ""
	for _, line := range env {
		if value, ok := strings.CutPrefix(line, "AGENTFLOW_SESSION_SECRET="); ok {
			sessionSecret = value
		}
	}
	token, err := auth.SignUser(&auth.User{
		ID: myScyllaFixtureUser, LoginName: myScyllaFixtureActor, AuthTime: time.Now(),
	}, sessionSecret)
	if err != nil {
		t.Fatal(err)
	}
	env = append(env,
		"AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_CONTROL_TOKEN="+rand.Text(),
		scyllaReturnAuditorPasswordEnv+"="+f.recoveryFixture.auditorPassword,
		scyllaMySQLRuntimeEnvPrefix+"TLS_CA_FILE="+workload.caFile,
		scyllaMySQLRuntimeEnvPrefix+"SOURCE_BINDING_FILE="+sourcePath,
		scyllaMySQLRuntimeEnvPrefix+"CANDIDATE_SHA256="+binding.CandidateIdentitySHA256,
		scyllaMySQLRuntimeEnvPrefix+"VERIFIED_GRANT_SHA256="+authority.VerifiedGrantSHA256,
		scyllaMySQLRuntimeEnvPrefix+"AUTHORITY_SHA256="+authoritySHA,
		scyllaMySQLRuntimeEnvPrefix+"PROJECT_ID="+binding.Source.ProjectID,
	)
	redact := reverseHandoffFixtureRedactor(append(append([]string{}, f.cli.secrets...), workload.apiDSN,
		workload.workerDSN, f.recoveryFixture.auditorPassword, sessionSecret, token))
	c.exec(t, "SET GLOBAL super_read_only=OFF")
	c.exec(t, "SET GLOBAL read_only=OFF")
	c.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+apiAccount+" ACCOUNT UNLOCK")
	c.exec(t, "ALTER USER "+workerAccount+" ACCOUNT UNLOCK")
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, statement := range []string{
			"SET GLOBAL super_read_only=OFF", "SET GLOBAL read_only=OFF",
			"ALTER USER " + apiAccount + " ACCOUNT LOCK", "ALTER USER " + workerAccount + " ACCOUNT LOCK",
			"SET GLOBAL super_read_only=ON",
		} {
			if _, err := c.admin.ExecContext(cleanup, statement); err != nil {
				t.Errorf("restore isolated SQL 065 runtime fence: %v", err)
			}
		}
	})

	command := func(role, dsn, phase, addr, apiBase string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, f.cli.binary, "-db-driver=mysql", "-role="+role, "-addr="+addr,
			"-workspaces="+filepath.Join(dir, role), "-worker-concurrency=1")
		cmd.Dir = f.cli.workdir
		cmd.Env = append(append([]string{}, env...), scyllaMySQLRuntimeEnvPrefix+"DSN="+dsn,
			scyllaMySQLRuntimeEnvPrefix+"PHASE="+phase, "AGENTFLOW_API_URL="+apiBase)
		return cmd
	}
	deny := func(cmd *exec.Cmd) {
		t.Helper()
		out, err := cmd.CombinedOutput()
		if _, ok := err.(*exec.ExitError); !ok || strings.Contains(string(out), " listening on ") ||
			!strings.Contains(string(out), "SQL 065") && !strings.Contains(string(out), "runtime session") {
			t.Fatalf("expected SQL 065 denial before listening: %v: %s", err, redact.Replace(string(out)))
		}
	}
	const loopback = "127.0.0.1:0"
	firstPhase, postPhase := executionstorage.ScyllaMySQLRuntimeFirstWrite, executionstorage.ScyllaMySQLRuntimeResume
	var historicalID string
	var historicalRevision int
	var historicalUpdate time.Time
	err = c.admin.QueryRowContext(ctx, `SELECT id, revision, updated_at FROM runs
		WHERE status='succeeded' AND workspace_cleaned_at IS NULL ORDER BY id LIMIT 1`).Scan(&historicalID, &historicalRevision, &historicalUpdate)
	if err != nil || historicalID == "" {
		t.Fatalf("SQL 065 fixture requires an imported terminal Run awaiting no ordinary cleanup: %v", err)
	}
	deny(command("api", workload.workerDSN, firstPhase, loopback, ""))
	deny(command("api", workload.apiDSN, postPhase, loopback, ""))
	c.exec(t, "SET PERSIST_ONLY super_read_only=OFF")
	deny(command("api", workload.apiDSN, firstPhase, loopback, ""))
	c.exec(t, "SET PERSIST_ONLY super_read_only=ON")
	start := func(role, dsn, phase, addr, apiBase string) (*cutoverFixtureProcess, string) {
		p := startCutoverFixtureProcess(t, command(role, dsn, phase, addr, apiBase), redact)
		var base string
		awaitCutoverFixture(t, ctx, "ordinary MySQL "+role+" listener", func() bool {
			_, tail, ok := strings.Cut(p.runningLog(t), "LoopForge "+role+" listening on ")
			base, _, _ = strings.Cut(tail, "\n")
			return ok && strings.HasPrefix(base, "http://127.0.0.1:")
		})
		return p, base
	}
	markSQL065FixturePhase(t, "runtime-api-start")
	api, base := start("api", workload.apiDSN, firstPhase, loopback, "")
	markSQL065FixturePhase(t, "runtime-worker-start")
	worker, _ := start("worker", workload.workerDSN, firstPhase, loopback, base)
	call := func(method, path string, body, into any, allowed ...int) {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.AddCookie(&http.Cookie{Name: "agentflow_user", Value: token})
		req.Header.Set("Origin", base)
		req.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("%s %s transport: %v", method, path, err)
		}
		defer resp.Body.Close()
		for _, code := range allowed {
			if resp.StatusCode == code {
				if into != nil {
					if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
						t.Fatal(err)
					}
				}
				return
			}
		}
		response, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		t.Fatalf("%s %s got %d want %v: %s", method, path, resp.StatusCode, allowed, redact.Replace(string(response)))
	}
	markSQL065FixturePhase(t, "runtime-runner-enrollment")
	var bind struct{ Code string }
	call(http.MethodGet, "/api/runs/"+historicalID, nil, nil, http.StatusOK)
	call(http.MethodPost, "/api/runs/"+historicalID+"/approve", nil, nil, http.StatusForbidden)
	call(http.MethodPost, "/api/runners/bind-codes", nil, &bind, http.StatusOK)
	if bind.Code == "" {
		t.Fatal("ordinary MySQL API did not issue a Runner binding code")
	}
	state, workspaces := filepath.Join(dir, "runner.json"), filepath.Join(dir, "runner-workspaces")
	runnerCmd := exec.CommandContext(ctx, workload.runnerBinary, "-server", base, "-name", "sql065-fixture",
		"-state", state, "-workspace", workspaces, "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
	runnerCmd.Env = []string{"PATH=" + os.Getenv("PATH"), "AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + bind.Code}
	runner := startCutoverFixtureProcess(t, runnerCmd, reverseHandoffFixtureRedactor([]string{bind.Code}))
	var runnerID string
	awaitCutoverFixture(t, ctx, "Runner registered to the scoped ordinary MySQL API", func() bool {
		runner.runningLog(t)
		var stateFile struct{ RunnerID string }
		raw, err := os.ReadFile(state)
		if err != nil || json.Unmarshal(raw, &stateFile) != nil || stateFile.RunnerID == "" {
			return false
		}
		var runners []domain.Runner
		call(http.MethodGet, "/api/runners?mine=1", nil, &runners, http.StatusOK)
		for _, item := range runners {
			if item.ID == stateFile.RunnerID && item.Status == domain.RunnerStatusOnline && item.OwnerUserID == myScyllaFixtureUser {
				runnerID = item.ID
				return true
			}
		}
		return false
	})
	project := binding.Source.ProjectID
	call(http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", map[string][]string{"projectIds": {project}}, nil, http.StatusOK)
	dispatch := map[string]string{"projectId": project, "workflowId": reverseRowsWorkflow().ID,
		"dispatchKey": "sql065-proof", "runnerId": runnerID}
	outside := map[string]string{"projectId": "other-project", "workflowId": reverseRowsWorkflow().ID,
		"dispatchKey": "sql065-outside", "runnerId": runnerID}
	call(http.MethodPost, "/api/runs/dispatch", outside, nil, http.StatusForbidden)
	outside["projectId"], outside["workflowId"] = project, "foreign-workflow"
	call(http.MethodPost, "/api/runs/dispatch", outside, nil, http.StatusForbidden)
	call(http.MethodPost, "/runners/tasks/foreign-task/start", nil, nil, http.StatusForbidden)
	markSQL065FixturePhase(t, "runtime-first-dispatch")
	var run domain.Run
	call(http.MethodPost, "/api/runs/dispatch", dispatch, &run, http.StatusCreated)
	id := run.ID
	if id == "" || run.ExecutionContext.ExecutionRunnerID != runnerID {
		t.Fatal("ordinary MySQL did not pin the new dispatch to the actual Runner")
	}
	var evidence executionstorage.ScyllaMySQLRuntimeFirstDispatch
	var receipt []byte
	if err := c.admin.QueryRowContext(ctx, "SELECT receipt FROM execution_scylladb_runtime_first_dispatch WHERE slot=1").Scan(&receipt); err != nil ||
		json.Unmarshal(receipt, &evidence) != nil || evidence.RunID != id || evidence.ProjectID != project ||
		evidence.DispatchKey != dispatch["dispatchKey"] || evidence.AuthoritySHA256 != authoritySHA || evidence.Fingerprint == "" {
		t.Fatalf("first-write evidence did not bind exactly to the committed dispatch: %v", err)
	}
	markSQL065FixturePhase(t, "runtime-runner-result")
	runPath := "/api/runs/" + id
	awaitCutoverFixture(t, ctx, "Runner result and waiting approval", func() bool {
		call(http.MethodGet, runPath, nil, &run, http.StatusOK)
		if domain.TerminalRunStatus(run.Status) {
			message := ""
			if node := run.Nodes["shell"]; node != nil {
				message = node.Error
			}
			var taskError string
			_ = c.admin.QueryRowContext(ctx, `SELECT COALESCE(JSON_UNQUOTE(JSON_EXTRACT(payload,'$.error')),'')
				FROM runner_tasks WHERE JSON_UNQUOTE(JSON_EXTRACT(payload,'$.runId'))=? AND provider='terminal' LIMIT 1`, id).Scan(&taskError)
			diagnostic := strings.ToLower(message + "\n" + taskError)
			kind := "other"
			switch {
			case strings.Contains(diagnostic, "permission denied"), strings.Contains(diagnostic, "operation not permitted"):
				kind = "permission"
			case strings.Contains(diagnostic, "sandbox"), strings.Contains(diagnostic, "bwrap"):
				kind = "sandbox"
			case strings.Contains(diagnostic, "timed out"), strings.Contains(diagnostic, "timeout"), strings.Contains(diagnostic, "deadline exceeded"):
				kind = "timeout"
			case strings.Contains(diagnostic, "no eligible runner"), strings.Contains(diagnostic, "runner unavailable"):
				kind = "runner-unavailable"
			}
			t.Logf("SQL065 failure before approval status=%s kind=%s", run.Status, kind)
			t.Fatalf("Run terminated before approval: %s: %s, Runner: %s", run.Status, redact.Replace(message), redact.Replace(taskError))
		}
		return run.Nodes["review"] != nil && run.Nodes["review"].Status == "waiting_approval"
	})
	if run.Nodes["shell"] == nil || !strings.Contains(run.Nodes["shell"].Output, "sql065-proof") {
		t.Fatal("Runner result was missing at approval")
	}
	markSQL065FixturePhase(t, "runtime-approval-and-artifact")
	review := run.Nodes["review"]
	call(http.MethodPost, runPath+"/approve", domain.HumanDecision{NodeID: review.NodeID, Context: "SQL 065 fixture approval",
		Expected: &domain.NodeDecisionExpectation{Status: review.Status, Attempt: review.Attempt, ReworkCount: review.ReworkCount}}, nil, http.StatusOK)
	awaitCutoverFixture(t, ctx, "persisted approved Run", func() bool {
		call(http.MethodGet, runPath, nil, &run, http.StatusOK)
		return run.Status == "succeeded" && run.Nodes["review"] != nil && run.Nodes["review"].Approval != nil
	})
	var artifactID string
	for _, item := range run.Artifacts {
		if item.NodeID == "shell" && item.Name == "report" {
			artifactID = item.ID
			break
		}
	}
	if artifactID == "" {
		t.Fatalf("approved Run did not list its original Runner artifact among %d artifacts", len(run.Artifacts))
	}
	artifact, err := http.NewRequestWithContext(ctx, http.MethodGet, base+runPath+"/artifacts/"+url.PathEscape(artifactID), nil)
	if err != nil {
		t.Fatal(err)
	}
	artifact.AddCookie(&http.Cookie{Name: "agentflow_user", Value: token})
	artifactResponse, err := (&http.Client{Timeout: 5 * time.Second}).Do(artifact)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(io.LimitReader(artifactResponse.Body, 1024))
	artifactResponse.Body.Close()
	if err != nil || artifactResponse.StatusCode != http.StatusOK || string(body) != "sql065-proof" {
		t.Fatalf("ordinary Runner artifact bytes were not preserved: HTTP %d, %d bytes, %v",
			artifactResponse.StatusCode, len(body), err)
	}

	markSQL065FixturePhase(t, "runtime-workspace-cleanup")
	var admission, cleanupTask string
	var cleaned, released bool
	t.Cleanup(func() {
		if !cleaned || !released || cleanupTask != domain.RunnerTaskSuccess {
			t.Logf("SQL065 persisted workspace cleaned=%t admission=%q cleanup task=%q", cleaned, admission, cleanupTask)
		}
	})
	awaitCutoverFixture(t, ctx, "original Runner workspace cleanup and admission release", func() bool {
		runner.runningLog(t)
		worker.runningLog(t)
		err := c.admin.QueryRowContext(ctx, `SELECT workspace_cleaned_at IS NOT NULL,
			COALESCE(admission_state,''), COALESCE((SELECT status FROM runner_tasks
				WHERE JSON_UNQUOTE(JSON_EXTRACT(payload,'$.runId'))=? AND JSON_UNQUOTE(JSON_EXTRACT(payload,'$.action'))=?
				ORDER BY created_at DESC,id DESC LIMIT 1),'')
			FROM runs WHERE id=?`, id, domain.RunnerTaskActionCleanupRun, id).Scan(&cleaned, &admission, &cleanupTask)
		if err != nil {
			t.Fatalf("read original Run cleanup status: %v", err)
		}
		released = admission == "released" || admission == "unstarted"
		return cleaned && released && cleanupTask == domain.RunnerTaskSuccess
	})
	var checkpointSHA string
	var checkpointBytes, chunkCount int
	if err := c.admin.QueryRowContext(ctx, `SELECT sha256, archive_bytes, archive_chunks FROM run_workspace_checkpoints
		WHERE run_id=? AND saved_at IS NOT NULL AND lease_until IS NULL`, id).Scan(&checkpointSHA, &checkpointBytes, &chunkCount); err != nil ||
		len(checkpointSHA) != 64 || checkpointBytes <= 0 || chunkCount <= 0 {
		t.Fatalf("Runner cleanup lacks a persisted and released workspace checkpoint: %v", err)
	}
	t.Log("SQL065 verified original artifact bytes, archived Runner workspace and reservation release before stopping writers")
	var historicalCleaned bool
	var historicalCheckpointRows, currentHistoricalRevision int
	var currentHistoricalUpdate time.Time
	err = c.admin.QueryRowContext(ctx, `SELECT workspace_cleaned_at IS NOT NULL, revision, updated_at,
		(SELECT COUNT(*) FROM run_workspace_checkpoints WHERE run_id=?) FROM runs WHERE id=?`, historicalID, historicalID).
		Scan(&historicalCleaned, &currentHistoricalRevision, &currentHistoricalUpdate, &historicalCheckpointRows)
	if err != nil || historicalCleaned || historicalCheckpointRows != 0 || currentHistoricalRevision != historicalRevision || !currentHistoricalUpdate.Equal(historicalUpdate) {
		t.Fatalf("SQL 065 ordinary cleanup changed prior imported terminal history: %v", err)
	}
	t.Log("SQL065 kept the prior imported terminal Run and its dispatch readable without starting workspace cleanup")
	markSQL065FixturePhase(t, "runtime-restart-replay")
	runner.stop(t)
	worker.stop(t)
	api.stop(t)
	deny(command("api", workload.apiDSN, firstPhase, loopback, ""))
	f.assertSourceFrozen(t)
	api, base = start("api", workload.apiDSN, postPhase, strings.TrimPrefix(base, "http://"), "")
	worker, _ = start("worker", workload.workerDSN, postPhase, loopback, base)
	var replay domain.Run
	call(http.MethodPost, "/api/runs/dispatch", dispatch, &replay, http.StatusOK, http.StatusCreated)
	if replay.ID != id || replay.Status != "succeeded" || replay.Nodes["review"] == nil || replay.Nodes["review"].Approval == nil || replay.Nodes["review"].Approval.UserID != myScyllaFixtureUser {
		t.Fatal("post-write restart did not reproduce the approved dispatch")
	}
	worker.stop(t)
	api.stop(t)
	var finalReceipt []byte
	var dispatchCount int
	if err := c.admin.QueryRowContext(ctx, `SELECT receipt, (SELECT COUNT(*) FROM run_dispatch_keys WHERE project_id=? AND dispatch_key=?)
		FROM execution_scylladb_runtime_first_dispatch WHERE slot=1`, project, dispatch["dispatchKey"]).Scan(&finalReceipt, &dispatchCount); err != nil ||
		dispatchCount != 1 || !bytes.Equal(receipt, finalReceipt) {
		t.Fatalf("post-write replay changed the dispatch ledger: %v", err)
	}
	f.assertSourceFrozen(t)
	t.Log("SQL065 ordinary MySQL API and Worker verified real Runner execution, persisted approval and exact post-write replay")

	markSQL065FixturePhase(t, "runtime-post-write-audit")
	c.exec(t, "ALTER USER "+apiAccount+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+workerAccount+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if report, err := audit(true, authoritySHA); err == nil || len(report) != 0 {
		t.Fatal("SQL 065 post-write audit accepted a writable candidate")
	}
	c.exec(t, "SET GLOBAL super_read_only=ON")
	if report, err := audit(false, authoritySHA); err == nil || len(report) != 0 {
		t.Fatal("SQL 065 post-write audit accepted absent source proof")
	}
	if report, err := audit(true, strings.Repeat("a", 64)); err == nil || len(report) != 0 {
		t.Fatal("SQL 065 post-write audit accepted different runtime authority")
	}
	firstDispatch, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	firstDispatchSHA := scyllaReverseReceiptDigest(append(firstDispatch, '\n'))
	rawAudit, err := audit(true, authoritySHA)
	var report executionstorage.ScyllaMySQLRuntimePostWriteAudit
	if err != nil || json.Unmarshal(rawAudit, &report) != nil || report.FirstRunID != id ||
		report.AuthoritySHA256 != authoritySHA || report.SourceBindingSHA256 != authority.SourceBindingSHA256 ||
		report.FirstDispatchSHA256 != firstDispatchSHA ||
		len(report.CandidateRowsSHA256) != 64 || report.RowCounts["runs"] < 2 || report.RowCounts["runner_tasks"] < 2 {
		t.Fatalf("could not audit the first approved ordinary Run and preserved history: %v", err)
	}
	if repeat, err := audit(true, authoritySHA); err != nil || !bytes.Equal(repeat, rawAudit) {
		t.Fatalf("SQL 065 post-write audit differed on an independently pinned repeat snapshot: %v", err)
	}
	deny(command("api", workload.apiDSN, postPhase, loopback, ""))
	f.assertSourceFrozen(t)
	t.Log("SQL065 fenced MySQL candidate audit verified first dispatch, settled rows and both original sources")
	if plan != nil {
		f.verifyScyllaMySQLRuntimeRestorePlan(t, c, plan, restore, id, dispatch["dispatchKey"], scyllaReverseReceiptDigest(rawAudit), report)
	}
}

func (f mysqlScyllaHandoffFixture) verifyScyllaMySQLRuntimeRestorePlan(t *testing.T, c reverseCandidateFixture, invoke func(bool, string) ([]byte, error),
	restore scyllaRuntimeRestoreFixtureCommand, runID, dispatchKey, auditSHA string, audit executionstorage.ScyllaMySQLRuntimePostWriteAudit,
) {
	markSQL065FixturePhase(t, "historical-restore-plan")
	for _, denial := range []struct {
		source bool
		hash   string
	}{{true, strings.Repeat("0", 64)}, {false, auditSHA}} {
		if raw, err := invoke(denial.source, denial.hash); err == nil || len(raw) != 0 {
			t.Fatal("SQL 065 restore plan accepted mismatched or absent proof")
		}
	}
	raw, err := invoke(true, auditSHA)
	var plan scylladb.MySQLScyllaRuntimeRestorePlan
	if err != nil || json.Unmarshal(raw, &plan) != nil || plan.Kind != "scylladb-mysql-runtime-restore-plan" || plan.Version != 3 ||
		plan.AuditSHA256 != auditSHA || plan.FirstRunID != runID || plan.Binding != audit.Binding ||
		plan.SourceBindingSHA256 != audit.SourceBindingSHA256 ||
		plan.CandidateRowsSHA256 != audit.CandidateRowsSHA256 || plan.RuntimeWriterAuthorized ||
		len(plan.Runs) != 1 || plan.Runs[0].RunID != runID || plan.Runs[0].DispatchKey != dispatchKey ||
		plan.Runs[0].Approvals != 1 || plan.Runs[0].Artifacts == 0 || len(plan.RequiresNativeMapping) == 0 ||
		len(plan.PlanSHA256) != 64 || len(plan.NativeRowsSHA256) != 64 || plan.NativeRowCounts["mantis_execution_run_commands"] != 1 ||
		plan.NativeRowCounts["mantis_execution_workspace_checkpoint_chunks"] < 2 || len(plan.ArchivedHistorySHA256) != 64 ||
		plan.ArchivedHistoryRows["runner_tasks"] < 2 || plan.ArchivedHistoryRows["run_workspace_checkpoints"] != 1 {
		t.Fatalf("could not plan exact additive ScyllaDB restore for the approved workload: %v", err)
	}
	var archived, digest string
	var size int64
	var count int
	var saved time.Time
	err = c.admin.QueryRowContext(t.Context(), `SELECT COALESCE(archive_id,''), sha256, archive_bytes, archive_chunks, saved_at
		FROM run_workspace_checkpoints WHERE run_id=?`, runID).Scan(&archived, &digest, &size, &count, &saved)
	if err != nil || audit.RowCounts["run_workspace_checkpoints"] == 0 || len(plan.Checkpoints) != 1 {
		t.Fatalf("SQL 065 plan has no original persisted MySQL checkpoint inventory: %v", err)
	}
	checkpoint := plan.Checkpoints[0]
	if checkpoint.RunID != runID || checkpoint.OriginalArchiveID != archived || checkpoint.ArchiveSHA256 != digest ||
		checkpoint.ArchiveBytes != size || checkpoint.OriginalChunks != count || !checkpoint.SavedAt.Equal(saved) ||
		checkpoint.NativeChunks <= 0 || len(checkpoint.NativeRowsSHA256) != 64 || len(checkpoint.OriginalManifestSHA256) != 64 {
		t.Fatal("SQL 065 plan did not preserve the checkpoint bound to the original MySQL Run")
	}
	if replay, err := invoke(true, auditSHA); err != nil || !bytes.Equal(replay, raw) {
		t.Fatalf("SQL 065 restore plan changed on independently pinned replay: %v", err)
	}
	file := filepath.Join(t.TempDir(), "verified-runtime-restore-plan.json")
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if raw, err := restore(migrationRuntimeRestoreVerify, file, plan.PlanSHA256); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "native readback is missing the approved historical restore preparation") {
		t.Fatalf("SQL 065 archived resume must reproduce the real plan and refuse its unpopulated target: %v", err)
	}
	t.Log("SQL065 reconstructed the plan from the authenticated SQL053 archive and rejected the unpopulated historical destination")
	f.assertSourceFrozen(t)
	t.Log("SQL065 restore plan preserved original Run ID and bound dispatch, approval, Runner artifact and ordinary workspace archive bytes")
	if os.Getenv(scyllaRuntimeRestoreCommitFixtureEnv) == "1" {
		f.verifyScyllaMySQLRuntimeRestoreCommit(t, c, restore, file, plan)
	}
}
