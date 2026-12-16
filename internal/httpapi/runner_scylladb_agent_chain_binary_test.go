// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore/scylladb"
)

func TestScyllaNativeAgentChainThroughHTTPAndProductionRunner(t *testing.T) {
	execution := os.Getenv("MANTIS_EXECUTION_BIN")
	if execution == "" {
		t.Skip("set MANTIS_EXECUTION_BIN to the production execution binary")
	}
	runnerBinary := scyllaNativeRunnerBinary(t)
	f := newScyllaRunnerHTTPFixture(t)
	requireScyllaWorkerBinaryCatalog(t, f, execution)
	api := makeScyllaGateReworkAPI(t, f)
	client := &http.Client{Timeout: 8 * time.Second}
	headers := map[string]string{"Authorization": "Bearer " + f.personalToken}
	call := func(method, path string, body any, status int, dst any) {
		t.Helper()
		scyllaRunnerRequest(t, f.ctx, client, api.URL, method, path, body, headers, status, dst)
	}
	var bind struct{ Code string }
	call(http.MethodPost, "/api/runners/bind-codes", nil, http.StatusOK, &bind)
	process, runnerID := startBoundScyllaNativeRunnerWithRuntime(t, f.ctx, runnerBinary, api.URL, bind.Code, f.runners, f.ownerID, func(bin string) []string {
		login := t.TempDir()
		const auth = `{"fixture":"chain-local-login"}`
		if err := os.WriteFile(filepath.Join(login, "auth.json"), []byte(auth), 0o600); err != nil {
			t.Fatal(err)
		}
		const codex = `#!/bin/sh
set -eu
case "$1" in
  --version) printf 'codex-cli 0.120.0\n'; exit 0 ;;
  exec) ;;
  *) exit 41 ;;
esac
case "$*" in
  *frozen-role-prompt*) ;;
  *) exit 42 ;;
esac
test "$(/bin/cat "$CODEX_HOME/auth.json")" = '` + auth + `'
test -z "${CODEX_API_KEY-}"
test -z "${AGENTFLOW_GIT_TOKEN-}"
test "$(/bin/cat original.txt)" = 'prepared once'
printf 'agent kept original workspace\n' > review.txt
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"fixture continued"}}'
`
		if err := os.WriteFile(filepath.Join(bin, "codex"), []byte(codex), 0o700); err != nil {
			t.Fatal(err)
		}
		return []string{"CODEX_HOME=" + login, "CODEX_API_KEY=discard-fixture-key"}
	})
	f.grantRunnerProject(t, runnerID)
	const profileID, roleID, flowID = "native-agent-profile", "native-agent-reviewer", "native-agent-workflow"
	call(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: profileID, ProjectID: scyllaRunnerProjectID,
		Name: "Native Agent", Driver: domain.SandboxDriverNative}, http.StatusOK, nil)
	role := domain.AgentDefinition{ID: roleID, Name: "Review", ProjectID: scyllaRunnerProjectID, ExecutorID: "codex", Prompt: "frozen-role-prompt"}
	call(http.MethodPut, "/api/agents", role, http.StatusOK, &role)
	workflow := domain.WorkflowDefinition{ID: flowID, ProjectID: scyllaRunnerProjectID, Name: "Native Agent chain", SandboxProfileID: profileID,
		Nodes: []domain.WorkflowNode{
			{ID: "prepare", Type: "script", Script: "printf 'prepared once\\n' >> original.txt"},
			{ID: "approve", Type: "approval", Name: "Approve use of the original workspace"},
			{ID: "review", Type: "agent", AgentID: roleID, ArtifactOutputs: []domain.ArtifactContract{{Name: "review", Path: "review.txt", Required: true}}},
		}, Edges: []domain.WorkflowEdge{{Source: "prepare", Target: "approve"}, {Source: "approve", Target: "review"}}}
	call(http.MethodPut, "/api/workflows", workflow, http.StatusOK, nil)
	call(http.MethodPost, "/api/workflows/"+flowID+"/publish", nil, http.StatusOK, nil)
	var run domain.Run
	dispatch := map[string]string{"workflowId": flowID, "projectId": scyllaRunnerProjectID, "runnerId": runnerID, "dispatchKey": "native-agent-chain", "input": "fixture-input"}
	call(http.MethodPost, "/api/runs/dispatch", dispatch, http.StatusCreated, &run)
	if len(run.NativeAgentRoles) != 0 {
		t.Fatal("the dispatch response exposed a frozen role")
	}
	role.Prompt, role.Version = "different-role-prompt", role.Version+1
	call(http.MethodPut, "/api/agents", role, http.StatusOK, nil)
	instances := requireNativeHTTPStore(t, func() (*scylladb.EngineInstancesRepo, error) {
		return scylladb.OpenEngineInstancesRepo(f.ctx, f.writer, f.keyspace)
	})
	worker := startScyllaExecutionWorkerProcess(t, f, execution)
	worker.ready(t, f.ctx, instances)
	var initial scylladb.FixedRunAdmission
	awaitMongoWorkbench(t, f.ctx, "original Shell receipt and detached approval", func() bool {
		worker.requireRunning(t)
		process.requireRunning(t)
		proof, found, err := f.runs.ReadFixedRunAdmission(f.ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		initial = proof
		return found && proof.Run.Status == "waiting"
	})
	if initial.Run.Nodes["review"].Attempt != 0 || initial.Run.NativeAgentRoles["review"].Prompt != "frozen-role-prompt" {
		t.Fatal("Agent started before approval or lost its frozen role")
	}
	first, err := scylladb.BuildFixedNativeScriptTask(initial.Run)
	if err != nil {
		t.Fatal(err)
	}
	predecessor, found := f.tasks.RunnerTask(first.ID)
	if !found || predecessor.Outputs == nil || !domain.ValidRunnerWorkspaceIdentity(predecessor.Outputs.WorkspaceIdentity) {
		t.Fatal("original Shell Runner receipt is missing")
	}
	decision := domain.HumanDecision{NodeID: "approve", Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
	call(http.MethodPost, "/api/runs/"+run.ID+"/approve", decision, http.StatusOK, nil)
	awaitMongoWorkbench(t, f.ctx, "Agent receipt and original workspace cleanup", func() bool {
		worker.requireRunning(t)
		process.requireRunning(t)
		settled, ok, err := f.runs.ReadFixedRunAdmission(f.ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if ok && settled.Run.Status == "failed" {
			t.Fatalf("Agent continuation failed: %+v", settled.Run.Nodes["review"])
		}
		if !ok || settled.State != scylladb.FixedAdmissionReleased {
			return false
		}
		if settled.Run.Status != "succeeded" || settled.Run.Generation <= initial.Run.Generation || settled.Ticket.Sequence != initial.Ticket.Sequence || settled.Run.WorkspaceCleanedAt.IsZero() {
			t.Fatal("Agent completion lost the approval generation, admission ticket or cleanup receipt")
		}
		return true
	})
	intent, found, err := f.runs.ReadFixedNativeScript(f.ctx, run.ID)
	if err != nil || !found || !intent.Completed {
		t.Fatalf("Agent intent did not retain its receipt: %v", err)
	}
	agent, found := f.tasks.RunnerTask(intent.Task.ID)
	wantSHA := sha256.Sum256([]byte("agent kept original workspace\n"))
	if !found || agent.Attempt != 1 || agent.Provider != "codex" || agent.Action != domain.RunnerTaskActionContinueAgent || agent.Invocation == nil ||
		agent.Invocation.Agent.Prompt != "frozen-role-prompt" || agent.Invocation.CredentialSource != domain.RuntimeAuthLocal ||
		len(agent.Invocation.Repositories) != 0 || agent.Outputs == nil || agent.Outputs.WorkspaceIdentity != predecessor.Outputs.WorkspaceIdentity ||
		agent.Outputs.FileBlobs["review.txt"].SHA256 != hex.EncodeToString(wantSHA[:]) || !strings.Contains(agent.Result, "fixture continued") {
		t.Fatal("Agent Runner receipt lost its provider, role, login scope, original workspace or artifact bytes")
	}
}
