// SPDX-License-Identifier: GPL-3.0-only

package main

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
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

const scyllaCombinedProcessFixtureEnv = "MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_RUNTIME_PROCESSES"

var combinedSQL067MySQLError = regexp.MustCompile(`^Error ([0-9]{1,5}) `)

func (f mysqlScyllaHandoffFixture) testScyllaCombinedRuntimeProcesses(t *testing.T, ctx context.Context, target reverseCandidateFixture,
	command func(string, string, string) *exec.Cmd, stageSHA, appliedSHA, historySHA string, source scyllaMySQLFamilyRuntimeSourceBinding,
	fenceSHA, predecessorDSN, auditorPassword, parentID, childID string,
) {
	t.Helper()
	roles := prepareScyllaCombinedFixtureRoles(t, target, target.binding, historySHA)
	if len(roles.ca) == 0 {
		t.Fatal("combined process test requires an independently trusted MySQL TLS certificate")
	}
	runAuthority := func(action, dsn string) []byte {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, target.admin)
		cmd := command(action, stageSHA, appliedSHA)
		cmd.Args = append(cmd.Args, "-db-reverse-candidate-writer-account="+roles.candidate.WriterAccount,
			"-db-reverse-candidate-reader-account="+roles.candidate.ReaderAccount)
		setting := scyllaCutoverFamilyTargetReaderEnv
		if action == authorizeScyllaCutoverMySQLRuntime {
			setting = scyllaCutoverFamilyTargetWriterEnv
		}
		cmd.Env = append(cmd.Env, setting+"="+dsn, scyllaCutoverRetainedHistoryDigest+"="+historySHA,
			scyllaCutoverMySQLRuntimeTLS+"="+roles.intent.TLSIdentitySHA256,
			scyllaCutoverMySQLRuntimeAPI+"="+roles.intent.APIAccount, scyllaCutoverMySQLRuntimeWorker+"="+roles.intent.WorkerAccount)
		out, err := cmd.CombinedOutput()
		if err != nil {
			for _, reason := range []string{"locked TLS roles", "exact locked API and Worker grants", "ordinary accounts unlocked",
				"other foreground sessions", "source fence differs", "retained predecessor", "MySQL family materialization differs"} {
				if bytes.Contains(out, []byte(reason)) {
					t.Fatalf("combined SQL 067 authority %s refused: %s", action, reason)
				}
			}
			t.Fatalf("combined SQL 067 authority %s failed: %T", action, err)
		}
		return out
	}
	target.exec(t, "ALTER USER "+combinedFixtureWriter+" ACCOUNT UNLOCK")
	approved := runAuthority(authorizeScyllaCutoverMySQLRuntime, roles.writerDSN)
	var decision executionstorage.ScyllaMySQLFamilyRuntimeAuthority
	if err := json.Unmarshal(approved, &decision); err != nil || decision.SourceFenceSHA256 != fenceSHA || decision.RetainedHistorySHA256 != historySHA ||
		decision.MaterializationSHA256 != appliedSHA || decision.AuthorizedAt.IsZero() {
		t.Fatal("combined SQL 067 authority omitted the original source or target digest")
	}
	target.exec(t, "ALTER USER "+combinedFixtureWriter+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+combinedFixtureReader+" ACCOUNT UNLOCK")
	if verified := runAuthority(verifyScyllaCutoverMySQLRuntime, roles.readerDSN); !bytes.Equal(verified, approved) {
		t.Fatal("combined SQL 067 independent authority differs from the authorized record")
	}
	target.exec(t, "ALTER USER "+combinedFixtureReader+" ACCOUNT LOCK")
	t.Log("RECOMMISSION_CUTOVER_EXECUTION_RUNTIME_AUTHORITY verified actual source, TLS grants, protected history and independent SQL decision")

	project, workflow, proof := seedScyllaCombinedRuntimeWorkload(t)
	var login string
	if err := target.admin.QueryRowContext(ctx, "SELECT login_name FROM users WHERE id=?", myScyllaFixtureUser).Scan(&login); err != nil || login == "" {
		t.Fatal("combined runtime fixture cannot identify the original authenticated actor")
	}
	dir := t.TempDir()
	state := filepath.Join(dir, "runner.json")
	bindingPath := filepath.Join(dir, "source.json")
	packed, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bindingPath, packed, 0o600); err != nil {
		t.Fatal(err)
	}
	secret := rand.Text()
	session, err := auth.SignUser(&auth.User{ID: myScyllaFixtureUser, LoginName: login, AuthTime: time.Now()}, secret)
	if err != nil {
		t.Fatal(err)
	}
	env := make([]string, 0, 20)
	for _, entry := range f.environment(f.cli.source) {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "AGENTFLOW_SESSION_SECRET", scyllaOfflineEnv + "ADMIN_PASSWORD", scyllaOfflineVerifyPasswordEnv:
			continue
		}
		env = append(env, entry)
	}
	env = append(env, "AGENTFLOW_SESSION_SECRET="+secret, "AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_CONTROL_TOKEN="+rand.Text(),
		"AGENTFLOW_PLATFORM_ADMINS="+login, reverseMySQLReaderEnv+"="+predecessorDSN, scyllaReturnAuditorPasswordEnv+"="+auditorPassword,
		scyllaMySQLRuntimeEnvPrefix+"TLS_CA_FILE="+os.Getenv(combinedFixtureCAEnv), scyllaMySQLRuntimeEnvPrefix+"FAMILY_SOURCE_BINDING_FILE="+bindingPath,
		scyllaMySQLRuntimeEnvPrefix+"AUTHORITY_SHA256="+scyllaReverseReceiptDigest(approved))
	redact := reverseHandoffFixtureRedactor(append(append([]string{}, f.cli.secrets...), predecessorDSN, roles.apiDSN, roles.workerDSN, auditorPassword, secret, session))
	for _, account := range []string{combinedFixtureAPI, combinedFixtureWorker} {
		target.exec(t, "ALTER USER "+account+" ACCOUNT UNLOCK")
		defer target.exec(t, "ALTER USER "+account+" ACCOUNT LOCK")
	}
	runtimeCommand := func(role, dsn, address, apiBase string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, f.cli.binary, "-db-driver=mysql", "-role="+role, "-addr="+address,
			"-worker-concurrency=1", "-workspaces="+filepath.Join(dir, role))
		cmd.Env = append(append([]string{}, env...), scyllaMySQLRuntimeEnvPrefix+"DSN="+dsn, "AGENTFLOW_API_URL="+apiBase)
		cmd.Dir = f.cli.workdir
		return cmd
	}
	if out, err := runtimeCommand("api", roles.workerDSN, "127.0.0.1:0", "").CombinedOutput(); err == nil || ctx.Err() != nil ||
		bytes.Contains(out, []byte(" listening on ")) || !bytes.Contains(out, []byte("runtime session")) {
		t.Fatal("combined SQL 067 did not prove role refusal before API startup")
	}
	t.Log("SQL067_PHASE wrong-role-refused")
	start := func(role, dsn, address, apiBase string) (*cutoverFixtureProcess, string) {
		t.Helper()
		t.Logf("SQL067_PHASE %s-start", role)
		process := startCutoverFixtureProcess(t, runtimeCommand(role, dsn, address, apiBase), redact)
		var addressURL string
		t.Cleanup(func() {
			select {
			case <-process.done:
			default:
				_ = process.cmd.Process.Signal(syscall.SIGTERM)
				select {
				case <-process.done:
				case <-time.After(3 * time.Second):
				}
			}
		})
		startup, stop := context.WithTimeout(ctx, 75*time.Second)
		defer stop()
		awaitCutoverFixture(t, startup, "combined SQL 067 "+role+" listener", func() bool {
			log, _ := os.ReadFile(process.log)
			select {
			case <-process.done:
				t.Fatalf("combined SQL 067 %s startup exited: %s", role, combinedSQL067StartupCategory(string(log), ctx.Err()))
			default:
			}
			for _, line := range strings.Split(string(log), "\n") {
				if _, tail, found := strings.Cut(line, role+" listening on "); found && strings.HasPrefix(tail, "http://127.0.0.1:") {
					addressURL = strings.TrimSpace(tail)
					return true
				}
			}
			return false
		})
		t.Logf("SQL067_PHASE %s-listening", role)
		return process, addressURL
	}
	api, base := start("api", roles.apiDSN, "127.0.0.1:0", "")
	worker, _ := start("worker", roles.workerDSN, "127.0.0.1:0", base)
	call := func(step, method, path string, input, output any, status int) {
		t.Helper()
		payload, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Origin", base)
		request.Header.Set("Content-Type", "application/json")
		request.AddCookie(&http.Cookie{Name: "agentflow_user", Value: session})
		response, err := (&http.Client{Timeout: 5 * time.Second}).Do(request)
		if err != nil {
			t.Fatalf("SQL067_FAILURE %s transport", step)
		}
		defer response.Body.Close()
		if response.StatusCode != status {
			if step == "run-approve" && response.StatusCode == http.StatusConflict {
				var detail struct{ Code, Error string }
				category := "unclassified"
				if json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&detail) == nil {
					switch {
					case detail.Code == domain.WorkspaceErrorBusy:
						category = "checkpoint-busy"
					case detail.Code == "run_decision_stale" || detail.Error == "节点状态已变化，请刷新后重试":
						category = "stale-decision"
					case detail.Error == "运行正在取消，请等待取消完成":
						category = "cancel-pending"
					case detail.Error == "run lease is held by another instance":
						category = "lease-held"
					case detail.Error == "run lease ownership or generation changed":
						category = "lease-lost"
					case detail.Code == "NON_SOP_RUN":
						category = "non-workflow-run"
					}
				}
				t.Logf("SQL067_FAILURE run-approve conflict-%s", category)
			}
			if response.StatusCode == http.StatusInternalServerError {
				var detail struct{ Error string }
				if json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&detail) == nil {
					if match := combinedSQL067MySQLError.FindStringSubmatch(detail.Error); match != nil {
						t.Logf("SQL067_FAILURE %s mysql-%s", step, match[1])
					}
				}
			}
			t.Fatalf("SQL067_FAILURE %s status-%d-expected-%d", step, response.StatusCode, status)
		}
		if output != nil && json.NewDecoder(response.Body).Decode(output) != nil {
			t.Fatalf("SQL067_FAILURE %s decode", step)
		}
	}
	readOld := func() [2]int {
		t.Helper()
		var parent, child domain.Run
		call("historical-parent", http.MethodGet, "/api/runs/"+parentID, nil, &parent, http.StatusOK)
		if parent.ID != parentID || parent.Status != "succeeded" {
			t.Fatal("SQL067_FAILURE historical-parent identity-or-state")
		}
		t.Log("SQL067_PHASE historical-parent-readable")
		call("historical-child", http.MethodGet, "/api/runs/"+childID, nil, &child, http.StatusOK)
		if child.ID != childID || child.Status != "succeeded" {
			t.Fatal("SQL067_FAILURE historical-child identity-or-state")
		}
		if child.ExecutionContext.ParentRunID != parentID {
			t.Fatal("SQL067_FAILURE historical-child lineage")
		}
		if child.Nodes["gate"] == nil || child.Nodes["gate"].Approval == nil {
			t.Fatal("SQL067_FAILURE historical-child approval")
		}
		return [2]int{parent.Revision, child.Revision}
	}
	priorRevisions := readOld()
	t.Log("SQL067_PHASE historical-family-readable")
	var bind struct{ Code string }
	call("runner-bind", http.MethodPost, "/api/runners/bind-codes", nil, &bind, http.StatusOK)
	if bind.Code == "" {
		t.Fatal("SQL067_FAILURE runner-bind missing-code")
	}
	t.Log("SQL067_PHASE runner-code-issued")
	runnerCmd := exec.CommandContext(ctx, os.Getenv(scyllaRecommissionRunnerFixtureBinaryEnv), "-server", base, "-name", "sql067-cutover",
		"-state", state, "-workspace", filepath.Join(dir, "runner-workspaces"), "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
	runnerCmd.Env = []string{"PATH=" + os.Getenv("PATH"), "AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + bind.Code}
	runner := startCutoverFixtureProcess(t, runnerCmd, reverseHandoffFixtureRedactor([]string{bind.Code}))
	var runnerID string
	awaitCutoverFixture(t, ctx, "combined SQL 067 Runner online", func() bool {
		runner.runningLog(t)
		var runners []domain.Runner
		call("runner-list", http.MethodGet, "/api/runners?mine=1", nil, &runners, http.StatusOK)
		for _, registered := range runners {
			if registered.Name == "sql067-cutover" && registered.Status == domain.RunnerStatusOnline && registered.OwnerUserID == myScyllaFixtureUser {
				runnerID = registered.ID
				return true
			}
		}
		return false
	})
	call("runner-share", http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", map[string][]string{"projectIds": {project}}, nil, http.StatusOK)
	t.Log("SQL067_PHASE runner-enrolled")
	dispatch := func(key string) map[string]string {
		return map[string]string{"projectId": project, "workflowId": workflow, "dispatchKey": key, "runnerId": runnerID}
	}
	execute := func(key string) domain.Run {
		t.Helper()
		var run domain.Run
		call("new-dispatch", http.MethodPost, "/api/runs/dispatch", dispatch(key), &run, http.StatusCreated)
		if run.ID == "" || run.ExecutionContext.ExecutionRunnerID != runnerID {
			t.Fatal("combined SQL 067 did not persist the selected Runner on the new dispatch")
		}
		t.Log("SQL067_PHASE dispatch-created")
		path := "/api/runs/" + run.ID
		awaitCutoverFixture(t, ctx, "combined SQL 067 real Runner output", func() bool {
			runner.runningLog(t)
			worker.runningLog(t)
			call("run-await-review", http.MethodGet, path, nil, &run, http.StatusOK)
			if domain.TerminalRunStatus(run.Status) {
				t.Fatalf("combined SQL 067 Run reached %s before review", run.Status)
			}
			return run.Nodes["review"] != nil && run.Nodes["review"].Status == "waiting_approval"
		})
		if run.Nodes["shell"] == nil || !strings.Contains(run.Nodes["shell"].Output, proof) {
			t.Fatal("combined SQL 067 did not persist the real Shell output")
		}
		review := run.Nodes["review"]
		call("run-approve", http.MethodPost, path+"/approve", domain.HumanDecision{NodeID: "review", Context: "SQL 067 Runner acceptance",
			Expected: &domain.NodeDecisionExpectation{Status: review.Status, Attempt: review.Attempt, ReworkCount: review.ReworkCount}}, nil, http.StatusOK)
		t.Log("SQL067_PHASE approval-committed")
		awaitCutoverFixture(t, ctx, "combined SQL 067 approved Run and cleanup", func() bool {
			call("run-await-cleanup", http.MethodGet, path, nil, &run, http.StatusOK)
			if run.Status != "succeeded" || run.Nodes["review"] == nil || run.Nodes["review"].Approval == nil || run.Nodes["review"].Approval.UserID != myScyllaFixtureUser {
				return false
			}
			var cleaned, checkpoint bool
			var admission, cleanupTask string
			err := target.admin.QueryRowContext(ctx, `SELECT workspace_cleaned_at IS NOT NULL, COALESCE(admission_state,''),
				EXISTS (SELECT 1 FROM run_workspace_checkpoints WHERE run_id=? AND saved_at IS NOT NULL AND lease_until IS NULL AND archive_chunks>0),
				COALESCE((SELECT status FROM runner_tasks
				WHERE JSON_UNQUOTE(JSON_EXTRACT(payload,'$.runId'))=? AND JSON_UNQUOTE(JSON_EXTRACT(payload,'$.action'))=?
				ORDER BY created_at DESC,id DESC LIMIT 1),'') FROM runs WHERE id=?`, run.ID, run.ID, domain.RunnerTaskActionCleanupRun, run.ID).
				Scan(&cleaned, &admission, &checkpoint, &cleanupTask)
			if err != nil {
				t.Fatalf("combined SQL 067 Run cleanup could not be read: %T", err)
			}
			return cleaned && checkpoint && cleanupTask == domain.RunnerTaskSuccess && (admission == "released" || admission == "unstarted")
		})
		t.Log("SQL067_PHASE checkpoint-and-cleanup-verified")
		return run
	}
	first := execute("sql067-proof-1")
	worker.stop(t)
	api.stop(t)
	api, base = start("api", roles.apiDSN, strings.TrimPrefix(base, "http://"), "")
	worker, _ = start("worker", roles.workerDSN, "127.0.0.1:0", base)
	if revisions := readOld(); revisions != priorRevisions {
		t.Fatal("combined SQL 067 restart changed a historical Run revision")
	}
	var replay domain.Run
	call("dispatch-replay", http.MethodPost, "/api/runs/dispatch", dispatch("sql067-proof-1"), &replay, http.StatusCreated)
	if replay.ID != first.ID || replay.Status != "succeeded" || replay.Nodes["review"] == nil || replay.Nodes["review"].Approval == nil ||
		replay.Nodes["review"].Approval.UserID != myScyllaFixtureUser {
		t.Fatal("combined SQL 067 restart changed the original dispatch or approval")
	}
	if second := execute("sql067-proof-2"); second.ID == first.ID {
		t.Fatal("combined SQL 067 produced a duplicate Run identity after restart")
	}
	if revisions := readOld(); revisions != priorRevisions {
		t.Fatal("combined SQL 067 new work changed a historical Run revision")
	}
	runner.stop(t)
	worker.stop(t)
	api.stop(t)
	t.Log("RECOMMISSION_CUTOVER_EXECUTION_RUNTIME_PROCESSES verified real API and Worker restart, original family, native Runner, approvals and new writes")
}

func combinedSQL067StartupCategory(log string, contextErr error) string {
	if contextErr != nil {
		return "process-context-ended"
	}
	log = strings.ToLower(log)
	for _, entry := range []struct{ text, category string }{
		{"runtime session requires", "runtime-session"},
		{"combined runtime authority requires", "runtime-authority"},
		{"requires the dedicated auditor", "unexpected-source-account"},
		{"requires dedicated read-only ScyllaDB credentials", "unexpected-source-credentials"},
		{"source fence", "source-fence"},
		{"verify SQL 067 predecessor", "predecessor-connection"},
		{"access denied", "access-denied"},
		{"permission denied", "permission-denied"},
		{"no such file", "missing-file"},
	} {
		if strings.Contains(log, entry.text) {
			return entry.category
		}
	}
	return "uncategorized"
}

func seedScyllaCombinedRuntimeWorkload(t *testing.T) (project, workflow, proof string) {
	t.Helper()
	const projectID, flowID, sandboxID = "sql067-live-project", "sql067-live-workflow", "sql067-live-sandbox"
	const marker = "Mantis SQL067 Runner proof"
	store, err := repo.OpenMySQLExecution(t.Context(), os.Getenv(scyllaFamilyArchiveMySQLFixtureDSN))
	if err != nil {
		t.Fatalf("could not prepare the active SQL 067 fixture project: %v", err)
	}
	defer store.Close()
	if err := store.PutProject(domain.Project{ID: projectID, Name: "SQL 067 runtime acceptance", OwnerID: myScyllaFixtureUser}); err != nil {
		t.Fatalf("could not create the active SQL 067 fixture project: %v", err)
	}
	if err := store.PutSandbox(domain.SandboxProfile{ID: sandboxID, ProjectID: projectID, Name: "Native Shell", Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatalf("could not seed the SQL 067 fixture sandbox: %v", err)
	}
	flow := reverseRowsWorkflow()
	flow.ID, flow.ProjectID, flow.Name, flow.SandboxProfileID = flowID, projectID, "SQL 067 with approval", sandboxID
	flow.SandboxSnapshot, flow.Version, flow.Revision, flow.Status = nil, 0, 0, ""
	flow.Nodes[0].Script = fmt.Sprintf("printf '%%s\\n' '%s'; printf '%%s' '%s' > report.bin", marker, marker)
	if err := store.PutWorkflow(flow); err != nil {
		t.Fatalf("could not seed the SQL 067 fixture workflow: %v", err)
	}
	if _, err := store.PublishWorkflow(flowID); err != nil {
		t.Fatalf("could not publish the SQL 067 fixture workflow: %v", err)
	}
	return projectID, flowID, marker
}
