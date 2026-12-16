// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
)

func TestScyllaExecutionBinarySeparateAPIAndWorkerApproveOriginalHubTask(t *testing.T) {
	runScyllaBinaryApproval(t, "", false, "")
}

func TestScyllaExecutionBinaryChainTerminalGateOriginalHubTask(t *testing.T) {
	for _, action := range []string{"approve", "reject", "cancel"} {
		t.Run(action, func(t *testing.T) { runScyllaBinaryApproval(t, action, false, "") })
	}
}

func TestScyllaExecutionBinaryChainIntermediateGateOriginalHubTask(t *testing.T) {
	for _, action := range []string{"approve", "reject", "cancel"} {
		t.Run(action, func(t *testing.T) { runScyllaBinaryApproval(t, action, true, "") })
	}
}

func TestScyllaExecutionBinaryChainMultipleGatesOriginalHubTask(t *testing.T) {
	for _, laterAction := range []string{"approve", "reject", "cancel"} {
		t.Run(laterAction, func(t *testing.T) { runScyllaBinaryApproval(t, "approve", true, laterAction) })
	}
}

func runScyllaBinaryApproval(t *testing.T, chainAction string, intermediate bool, laterGateAction string) {
	executionBin, runnerBin, hubBin := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN"), os.Getenv("MANTIS_HUB_BIN")
	if executionBin == "" || runnerBin == "" || hubBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN, MANTIS_RUNNER_BIN and MANTIS_HUB_BIN")
	}
	_, writer, _, keyspace := newScyllaHTTPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	env := scyllaBinaryEnv(keyspace, "AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true")
	first := startMongoFixtureProcess(t, root, "scylla-api-source", executionBin, env,
		"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
	base := executionProcessURL(t, ctx, first)
	call := mongoExecutionHTTPCall(t, ctx)
	call(base, http.MethodGet, "/api/health", nil, nil, http.StatusOK, nil)
	call(base, http.MethodGet, "/api/runs", nil, nil, http.StatusUnauthorized, nil)

	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User domain.User }
		session := call(base, http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": "scylla-fixture-only-passphrase"}, nil, http.StatusOK, &result)
		if session == nil || result.User.ID <= 0 {
			t.Fatalf("Scylla API did not issue the %s account and session", login)
		}
		return session, result.User.ID
	}
	owner, ownerID := register("scylla-fixture-owner")
	reviewer, reviewerID := register("scylla-fixture-reviewer")
	viewer, viewerID := register("scylla-fixture-viewer")
	outsider, _ := register("scylla-fixture-outsider")
	const projectID, workflowID, sandboxID = "scylla-native-approval", "scylla-approval-flow", "native-proof"
	call(base, http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Scylla native approval", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: reviewerID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}, owner, http.StatusOK, nil)
	call(base, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Native proof", ProjectID: projectID,
		Driver: domain.SandboxDriverNative,
	}, owner, http.StatusOK, nil)
	const proof = "Mantis Scylla approved original native attempt"
	const filePath = "approval-proof.txt"
	workflow := domain.WorkflowDefinition{ID: workflowID, Name: "Native proof approval",
		ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
				Script:          "printf '%s\\n' '" + proof + "'; printf '%s' '" + proof + "' > " + filePath,
				ArtifactOutputs: []domain.ArtifactContract{{Name: "approval-proof", Path: filePath, Required: true}}},
			{ID: "gate", Name: "Review Runner proof", Type: "approval"},
		},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}},
	}
	if chainAction != "" {
		workflow.Nodes = append(workflow.Nodes, domain.WorkflowNode{ID: "prepare", Name: "Prepare", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1, Script: "printf 'prepare chain log\\n'; printf once >> state.txt", ArtifactOutputs: []domain.ArtifactContract{{Name: "state", Path: "state.txt", Required: true}}})
		workflow.Nodes[0].Script = `[ "$(/bin/cat state.txt)" = once ] || exit 12
` + workflow.Nodes[0].Script
		workflow.Edges = append(workflow.Edges, domain.WorkflowEdge{ID: "prepare-proof", Source: "prepare", Target: "proof", When: "success"})
	}
	const finalLog = "finish chain log"
	beforeGate, beforeArtifact, beforeBody, beforeLog := "proof", "approval-proof", proof, proof
	initialArtifacts := 2
	if intermediate {
		workflow.Edges = []domain.WorkflowEdge{
			{ID: "prepare-gate", Source: "prepare", Target: "gate", When: "success"},
			{ID: "gate-proof", Source: "gate", Target: "proof", When: "success"},
			{ID: "proof-finish", Source: "proof", Target: "finish", When: "success"},
		}
		workflow.Nodes = append(workflow.Nodes, domain.WorkflowNode{ID: "finish", Name: "Finish", Type: "script", ScriptLanguage: "shell",
			Script: `[ "$(/bin/cat approval-proof.txt)" = '` + proof + `' ] || exit 13
printf '` + finalLog + `\n'`})
		beforeGate, beforeArtifact, beforeBody, beforeLog = "prepare", "state", "once", "prepare chain log"
		initialArtifacts = 1
	}
	const secondGate, finalGate = "review-proof", "review-finish"
	if laterGateAction != "" {
		workflow.Edges[2] = domain.WorkflowEdge{ID: "proof-review", Source: "proof", Target: secondGate, When: "success"}
		workflow.Edges = append(workflow.Edges,
			domain.WorkflowEdge{ID: "review-finish", Source: secondGate, Target: "finish", When: "success"},
			domain.WorkflowEdge{ID: "finish-final-review", Source: "finish", Target: finalGate, When: "success"})
		workflow.Nodes = append(workflow.Nodes,
			domain.WorkflowNode{ID: secondGate, Name: "Review second Runner receipt", Type: "approval"},
			domain.WorkflowNode{ID: finalGate, Name: "Review final Runner receipt", Type: "approval"})
	}
	call(base, http.MethodPut, "/api/workflows", workflow, owner, http.StatusOK, nil)
	call(base, http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)
	var platformToken struct{ Token string }
	call(base, http.MethodPost, "/api/auth/tokens", map[string]string{"name": "Hub dispatch"}, owner, http.StatusCreated, &platformToken)
	var binding struct{ Code string }
	call(base, http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
	if platformToken.Token == "" || binding.Code == "" {
		t.Fatal("Scylla API did not issue the required credentials")
	}
	accounts, err := scylladb.OpenAccountsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := scylladb.OpenRunnersRepo(ctx, writer, keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	runner, runnerID := startBoundScyllaNativeRunner(t, ctx, runnerBin, base, binding.Code, runners, ownerID)
	call(base, http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	worker := startMongoFixtureProcess(t, root, "scylla-approval-worker", executionBin, env,
		"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
	hub := launchMongoWorkbenchHub(t, ctx, hubBin, base, projectID, workflowID, runnerID, platformToken.Token)
	var receipt mongoWorkbenchHubDispatch
	awaitMongoWorkbench(t, ctx, "Hub dispatch to actual native Scylla API", func() bool {
		worker.requireRunning(t)
		receipt = hub.submit()
		return receipt.RunID != "" && receipt.TaskID == hub.taskID && receipt.Key != ""
	})
	second := startMongoFixtureProcess(t, root, "scylla-api-review", executionBin, env,
		"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
	reviewURL := executionProcessURL(t, ctx, second)
	if chainAction == "" {
		t.Run("issue_closure", func(t *testing.T) {
			verifyScyllaBinaryIssueClosure(t, ctx, base, reviewURL, projectID, reviewer, viewer, outsider, reviewerID)
		})
	}
	path := "/api/runs/" + receipt.RunID
	var run domain.Run
	awaitMongoWorkbench(t, ctx, "original native Runner reaches the review gate", func() bool {
		worker.requireRunning(t)
		runner.requireRunning(t)
		call(reviewURL, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
		if run.Status == "failed" || run.Status == "cancelled" {
			t.Fatalf("script before approval ended at %s: %+v", run.Status, run.Nodes["proof"])
		}
		return run.Status == "waiting" && run.Nodes["gate"] != nil && run.Nodes["gate"].Status == "waiting_approval"
	})
	proofNode := run.Nodes[beforeGate]
	if proofNode == nil || proofNode.Status != "succeeded" || !strings.Contains(proofNode.Output, beforeLog) || run.ExecutionContext.ExecutionRunnerID != runnerID {
		t.Fatalf("waiting run did not preserve original Runner output: %+v", proofNode)
	}
	assertSuccessorsPending := func(run domain.Run) {
		t.Helper()
		for _, id := range []string{"proof", "finish"} {
			node := run.Nodes[id]
			if node == nil || node.Status != "pending" || node.Attempt != 0 || !node.StartedAt.IsZero() {
				t.Fatalf("gate allowed successor %s to run: %+v", id, node)
			}
		}
	}
	if intermediate {
		assertSuccessorsPending(run)
	}
	var fileID string
	for _, item := range run.Artifacts {
		if item.NodeID == beforeGate && item.Name == beforeArtifact {
			fileID = item.ID
			break
		}
	}
	if fileID == "" {
		t.Fatal("waiting run omitted the original Runner artifact")
	}
	assertArtifact := func() {
		t.Helper()
		var file string
		call(reviewURL, http.MethodGet, path+"/artifacts/"+url.PathEscape(fileID), nil, viewer, http.StatusOK, &file)
		if file != beforeBody {
			t.Fatal("downloaded artifact differs from the native Runner result")
		}
	}
	assertArtifact()
	var byKey struct {
		ID      string `json:"id"`
		Settled bool   `json:"dispatchSettled"`
	}
	lookup := "/api/runs/by-dispatch-key/" + url.PathEscape(receipt.Key) + "?projectId=" + url.QueryEscape(projectID)
	call(reviewURL, http.MethodGet, lookup, nil, viewer, http.StatusOK, &byKey)
	if byKey.ID != receipt.RunID || byKey.Settled {
		t.Fatalf("run was settled while it still awaited approval: %+v", byKey)
	}
	tasks, err := scylladb.OpenRunnerTasksRepo(ctx, writer, keyspace, runners)
	if err != nil {
		t.Fatal(err)
	}
	taskID, err := scylladb.FixedNativeScriptTaskID(run.ID, "proof", 1)
	if err != nil {
		t.Fatal(err)
	}
	var held scylladb.FixedRunAdmission
	var originalClaim scylladb.FixedWorkerClaim
	var runs *scylladb.RunsRepo
	var firstTask domain.RunnerTask
	var logs runstore.LogPage
	if chainAction != "" {
		runs, err = scylladb.OpenRunsRepo(ctx, writer, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		var ok bool
		held, ok, err = runs.ReadFixedRunAdmission(ctx, run.ID)
		if err != nil || !ok || held.State != scylladb.FixedAdmissionHeld || held.Run.Generation < 1 || held.Run.Revision != run.Revision || held.Run.OwnerInstanceID != "" || !held.Run.LeaseUntil.IsZero() || len(held.Run.Artifacts) != initialArtifacts {
			t.Fatalf("waiting chain lost its held ticket or retained a lease: %v", err)
		}
		originalClaim, ok, err = runs.ReadCurrentFixedWorkerClaim(ctx, run.ID)
		if err != nil || !ok || originalClaim.Ticket != held.Ticket || originalClaim.Live {
			t.Fatalf("waiting claim changed: %v", err)
		}
		first, err := scylladb.BuildFixedNativeScriptTask(held.Run)
		if err != nil {
			t.Fatal(err)
		}
		firstTask, ok = tasks.RunnerTask(first.ID)
		if !ok || firstTask.Attempt != 1 || firstTask.Status != domain.RunnerTaskSuccess || firstTask.Outputs == nil {
			t.Fatal("missing original prepare receipt")
		}
		intent, ok, err := runs.ReadFixedNativeScript(ctx, run.ID)
		if err != nil || !ok || intent.Task.NodeID != beforeGate ||
			intermediate && intent.Task.ID != firstTask.ID || !intermediate && intent.Task.ExpectedWorkspaceIdentity != firstTask.Outputs.WorkspaceIdentity {
			t.Fatalf("wrong continuation: %v", err)
		}
		taskID = intent.Task.ID
		call(reviewURL, http.MethodGet, path+"/logs", nil, viewer, http.StatusOK, &logs)
		var start, end int64
		for _, log := range logs.Logs {
			if log.Context.Attempt != 1 {
				continue
			}
			if strings.Contains(log.Body, "prepare chain log") {
				start = log.Sequence
			}
			if strings.Contains(log.Body, proof) {
				end = log.Sequence
			}
		}
		if start <= 0 || intermediate && end != 0 || !intermediate && end <= start {
			t.Fatal("missing ordered script logs")
		}
	}
	scriptAttempt, found := tasks.RunnerTask(taskID)
	if !found || scriptAttempt.Attempt != 1 || scriptAttempt.Status != domain.RunnerTaskSuccess || scriptAttempt.StartedAt == nil {
		t.Fatal("waiting run did not retain the successful original script attempt")
	}
	waitingRevision := run.Revision
	worker.stop()
	worker = startMongoFixtureProcess(t, root, "scylla-approval-successor", executionBin, env,
		"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
	awaitMongoWorkbench(t, ctx, "replacement Scylla Worker readiness", func() bool {
		worker.requireRunning(t)
		return strings.Contains(worker.logs(), "ScyllaDB execution Worker ready")
	})
	call(reviewURL, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
	if run.Status != "waiting" || run.Revision != waitingRevision || run.Nodes["gate"] == nil || run.Nodes["gate"].Status != "waiting_approval" {
		t.Fatal("replacement Worker changed the persisted approval gate")
	}
	gate := run.Nodes["gate"]
	const reviewNote = "Checked original Runner artifact"
	decision := domain.HumanDecision{NodeID: gate.NodeID, Context: reviewNote,
		Expected: &domain.NodeDecisionExpectation{Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}
	call(reviewURL, http.MethodGet, path, nil, outsider, http.StatusForbidden, nil)
	call(reviewURL, http.MethodPost, path+"/approve", decision, viewer, http.StatusForbidden, nil)
	if chainAction != "" {
		stage, ok, err := runs.ReadFixedRunAdmission(ctx, run.ID)
		if err != nil || !ok || stage.Ticket != held.Ticket || stage.Run.Revision != waitingRevision || stage.Run.Generation != held.Run.Generation || stage.Run.OwnerInstanceID != "" || !stage.Run.LeaseUntil.IsZero() {
			t.Fatalf("replacement Worker changed gate: %v", err)
		}
		// A revoked reviewer must lose access even through the peer API.
		setReviewerRole := func(from, to string) {
			t.Helper()
			var project domain.Project
			call(base, http.MethodGet, "/api/projects/"+projectID, nil, owner, http.StatusOK, &project)
			if project.ID != projectID || project.OwnerID != ownerID || project.MembersVersion == "" {
				t.Fatal("owner read did not return the current project roster version")
			}
			i := slices.IndexFunc(project.Members, func(m domain.ProjectMember) bool { return m.UserID == reviewerID })
			if i < 0 || project.Members[i].Role != from {
				t.Fatalf("expected reviewer %d to have role %q before update", reviewerID, from)
			}
			project.Members[i].Role = to
			call(base, http.MethodPut, "/api/projects", project, owner, http.StatusOK, nil)
		}
		setReviewerRole(domain.ProjectRoleMember, domain.ProjectRoleViewer)
		call(reviewURL, http.MethodPost, path+"/"+chainAction, decision, reviewer, http.StatusForbidden, nil)
		setReviewerRole(domain.ProjectRoleViewer, domain.ProjectRoleMember)
		call(reviewURL, http.MethodPost, path+"/reject", domain.RejectRequest{NodeID: "gate", TargetID: "proof", Expected: decision.Expected}, reviewer, http.StatusBadRequest, nil)
		resumes := intermediate && chainAction == "approve"
		wantGeneration := held.Run.Generation
		if resumes {
			worker.stop()
			wantGeneration++
		}
		call(reviewURL, http.MethodPost, path+"/"+chainAction, decision, reviewer, http.StatusOK, nil)
		call(base, http.MethodPost, path+"/approve", decision, reviewer, http.StatusConflict, nil)
		call(base, http.MethodPost, path+"/reject", decision, reviewer, http.StatusConflict, nil)
		var resumedTaskID string
		if resumes {
			var approved domain.Run
			call(base, http.MethodGet, path, nil, viewer, http.StatusOK, &approved)
			if approved.Status != "running" || approved.Nodes["gate"].Approval == nil || approved.Nodes["proof"].Attempt != 1 ||
				approved.Nodes["finish"].Attempt != 0 || approved.Generation != held.Run.Generation {
				t.Fatal("approval did not persist the successor intent while Workers were stopped")
			}
			intent, found, err := runs.ReadFixedNativeScript(ctx, run.ID)
			if err != nil || !found || intent.Task.NodeID != "proof" || intent.Task.ExpectedWorkspaceIdentity != firstTask.Outputs.WorkspaceIdentity {
				t.Fatalf("durable successor has the wrong workspace: %v", err)
			}
			resumedTaskID = intent.Task.ID
			if _, found := tasks.RunnerTask(resumedTaskID); found {
				t.Fatal("decision published Runner work before the replacement Worker took the lease")
			}
			worker = startMongoFixtureProcess(t, root, "scylla-approval-resume-worker", executionBin, env,
				"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
		}
		want := map[string]string{"approve": "succeeded", "reject": "failed", "cancel": "cancelled"}[chainAction]
		var secondTask domain.RunnerTask
		if laterGateAction != "" {
			waitAt := func(id string, generation int) scylladb.FixedRunAdmission {
				t.Helper()
				var pending scylladb.FixedRunAdmission
				awaitMongoWorkbench(t, ctx, "original execution reaches "+id, func() bool {
					worker.requireRunning(t)
					runner.requireRunning(t)
					var found bool
					pending, found, err = runs.ReadFixedRunAdmission(ctx, run.ID)
					if err != nil || !found {
						t.Fatalf("cannot read persisted gate %s: %v", id, err)
					}
					if domain.TerminalRunStatus(pending.Run.Status) {
						t.Fatalf("run ended before %s: %s", id, pending.Run.Status)
					}
					return pending.Run.Status == "waiting" && pending.Run.Nodes[id].Status == "waiting_approval"
				})
				call(reviewURL, http.MethodGet, lookup, nil, viewer, http.StatusOK, &byKey)
				if pending.State != scylladb.FixedAdmissionHeld || pending.Ticket != held.Ticket ||
					pending.Run.Generation != generation || pending.Run.OwnerInstanceID != "" || !pending.Run.LeaseUntil.IsZero() ||
					pending.Run.Nodes["gate"].Approval == nil || byKey.ID != receipt.RunID || byKey.Settled {
					t.Fatalf("gate %s lost the original ticket or paused state", id)
				}
				return pending
			}
			pending := waitAt(secondGate, wantGeneration)
			if pending.Run.Nodes["finish"].Attempt != 0 || pending.Run.Nodes[finalGate].Status != "pending" {
				t.Fatal("second approval did not block all downstream work")
			}
			workspace := filepath.Join(filepath.Dir(runner.logPath), "workspace", "runs", run.ID, "workspace")
			if _, err := os.Stat(workspace); err != nil {
				t.Fatalf("second gate lost the original workspace: %v", err)
			}
			var found bool
			secondTask, found = tasks.RunnerTask(resumedTaskID)
			if !found || secondTask.Attempt != 1 || secondTask.Status != domain.RunnerTaskSuccess ||
				secondTask.Outputs == nil || secondTask.Outputs.WorkspaceIdentity != firstTask.Outputs.WorkspaceIdentity {
				t.Fatal("second gate did not retain its successful source on the same Runner workspace")
			}

			second.stop()
			replacement := startMongoFixtureProcess(t, root, "scylla-api-multiple-gates-replacement", executionBin, env,
				"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
			reviewURL = executionProcessURL(t, ctx, replacement)
			var reloaded domain.Run
			call(reviewURL, http.MethodGet, path, nil, viewer, http.StatusOK, &reloaded)
			if reloaded.Revision != pending.Run.Revision || reloaded.Nodes[secondGate].Status != "waiting_approval" ||
				!reflect.DeepEqual(reloaded.Nodes["gate"].Approval, pending.Run.Nodes["gate"].Approval) {
				t.Fatal("replacement API lost an earlier decision or the current gate")
			}
			call(reviewURL, http.MethodPost, path+"/approve", decision, reviewer, http.StatusConflict, nil)
			call(reviewURL, http.MethodPost, path+"/reject", decision, reviewer, http.StatusConflict, nil)
			later := domain.HumanDecision{NodeID: secondGate, Context: reviewNote,
				Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
			setReviewerRole(domain.ProjectRoleMember, domain.ProjectRoleViewer)
			call(reviewURL, http.MethodPost, path+"/"+laterGateAction, later, reviewer, http.StatusForbidden, nil)
			setReviewerRole(domain.ProjectRoleViewer, domain.ProjectRoleMember)
			staleLater := later
			staleLater.Expected = &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 2}
			call(reviewURL, http.MethodPost, path+"/approve", staleLater, reviewer, http.StatusConflict, nil)
			var previousFence scylladb.FixedWorkerLeaseFence
			if laterGateAction == "approve" {
				_, ready, ok := strings.Cut(worker.logs(), "ScyllaDB execution Worker ready worker_id=")
				workerID, _, _ := strings.Cut(ready, " ")
				if !ok || workerID == "" || workerID == originalClaim.WorkerID {
					t.Fatal("could not identify the Worker that executed the second Shell stage")
				}
				previousFence = scylladb.FixedWorkerLeaseFence{FirstClaim: originalClaim.Guard, WorkerID: workerID, Generation: wantGeneration}
				worker.stop()
			}
			call(reviewURL, http.MethodPost, path+"/"+laterGateAction, later, reviewer, http.StatusOK, nil)
			call(base, http.MethodPost, path+"/approve", later, reviewer, http.StatusConflict, nil)
			call(base, http.MethodPost, path+"/reject", later, reviewer, http.StatusConflict, nil)
			want = map[string]string{"approve": "succeeded", "reject": "failed", "cancel": "cancelled"}[laterGateAction]
			if laterGateAction == "approve" {
				blobs, err := scylladb.OpenArtifactsRepo(ctx, writer, keyspace)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := runs.CompleteFixedNativeScript(ctx, previousFence, tasks, blobs); !errors.Is(err, runstore.ErrRunLeaseLost) {
					t.Fatalf("second approval left the previous Worker authorized to overwrite the run: %v", err)
				}
				finishIntent, found, err := runs.ReadFixedNativeScript(ctx, run.ID)
				if err != nil || !found || finishIntent.Task.NodeID != "finish" || finishIntent.Task.ExpectedWorkspaceIdentity != firstTask.Outputs.WorkspaceIdentity {
					t.Fatalf("second decision lost the exact successor intent: %v", err)
				}
				if _, found := tasks.RunnerTask(finishIntent.Task.ID); found {
					t.Fatal("second approval permitted a Runner publication without a replacement Worker")
				}
				worker = startMongoFixtureProcess(t, root, "scylla-approval-final-worker", executionBin, env,
					"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
				wantGeneration++
				atFinal := waitAt(finalGate, wantGeneration)
				if atFinal.Run.Nodes[secondGate].Approval == nil || atFinal.Run.Nodes[secondGate].Approval.UserID != reviewerID {
					t.Fatal("terminal gate lost the second approval")
				}
				call(reviewURL, http.MethodPost, path+"/reject", later, reviewer, http.StatusConflict, nil)
				final := later
				final.NodeID = finalGate
				call(reviewURL, http.MethodPost, path+"/approve", final, reviewer, http.StatusOK, nil)
				call(base, http.MethodPost, path+"/reject", final, reviewer, http.StatusConflict, nil)
			}
		}
		awaitMongoWorkbench(t, ctx, "original chain ticket released after cleanup", func() bool {
			worker.requireRunning(t)
			call(reviewURL, http.MethodGet, lookup, nil, viewer, http.StatusOK, &byKey)
			return byKey.ID == receipt.RunID && byKey.Settled
		})
		final, ok, err := runs.ReadFixedRunAdmission(ctx, run.ID)
		if err != nil || !ok || final.State != scylladb.FixedAdmissionReleased || final.Run.ID != receipt.RunID || final.Run.Status != want || final.Run.WorkspaceCleanedAt.IsZero() || final.Run.Generation != wantGeneration || final.Run.Revision <= waitingRevision || final.Run.OwnerInstanceID != "" || !final.Run.LeaseUntil.IsZero() || final.Ticket.Sequence != held.Ticket.Sequence || final.Ticket.Epoch != held.Ticket.Epoch || final.Ticket.Version != held.Ticket.Version+1 || final.Ticket.OperationID == held.Ticket.OperationID || final.Ticket.RunnerID != runnerID || final.Ticket.RunID != run.ID {
			t.Fatalf("incorrect release: %v", err)
		}
		claim, ok, err := runs.ReadCurrentFixedWorkerClaim(ctx, run.ID)
		if err != nil || !ok || claim != originalClaim {
			t.Fatalf("lost original claim: %v", err)
		}
		var after runstore.LogPage
		call(reviewURL, http.MethodGet, path+"/logs", nil, viewer, http.StatusOK, &after)
		if len(final.Run.Artifacts) < initialArtifacts || !slices.Equal(final.Run.Artifacts[:initialArtifacts], held.Run.Artifacts) ||
			!resumes && !reflect.DeepEqual(logs, after) {
			t.Fatal("script history changed")
		}
		if resumes && want == "succeeded" {
			resumed, found := tasks.RunnerTask(resumedTaskID)
			if !found || resumed.Attempt != 1 || resumed.Status != domain.RunnerTaskSuccess || resumed.Outputs == nil ||
				resumed.Outputs.WorkspaceIdentity != firstTask.Outputs.WorkspaceIdentity || final.Run.Nodes["finish"].Status != "succeeded" ||
				final.Run.Nodes["finish"].Attempt != 1 || after.Sequence <= logs.Sequence {
				t.Fatal("replacement Worker did not run both successors on the original workspace")
			}
			var before, proofLog, finishLog int64
			for _, log := range after.Logs {
				switch {
				case strings.Contains(log.Body, beforeLog):
					before = log.Sequence
				case strings.Contains(log.Body, proof):
					proofLog = log.Sequence
				case strings.Contains(log.Body, finalLog):
					finishLog = log.Sequence
				}
			}
			if before <= 0 || proofLog <= before || finishLog <= proofLog {
				t.Fatal("successor logs lost their sequence across the approval")
			}
		}
		for _, before := range []domain.RunnerTask{firstTask, scriptAttempt} {
			if got, found := tasks.RunnerTask(before.ID); !found || !reflect.DeepEqual(got, before) {
				t.Fatal("Runner receipt changed")
			}
		}
		assertArtifact()
		if laterGateAction != "" {
			if got, found := tasks.RunnerTask(secondTask.ID); !found || !reflect.DeepEqual(got, secondTask) {
				t.Fatal("original continuation receipt changed after the next approval")
			}
			wantDecisions := []string{"gate"}
			switch laterGateAction {
			case "approve":
				wantDecisions = append(wantDecisions, secondGate, finalGate)
			case "reject":
				wantDecisions = append(wantDecisions, secondGate)
			}
			var decisions []string
			ids := map[string]bool{}
			for _, item := range final.Run.Artifacts {
				if item.Name == "decision" {
					if ids[item.ID] {
						t.Fatal("two gates share a decision artifact")
					}
					ids[item.ID] = true
					decisions = append(decisions, item.NodeID)
					var text string
					call(reviewURL, http.MethodGet, path+"/artifacts/"+url.PathEscape(item.ID), nil, viewer, http.StatusOK, &text)
					if !strings.Contains(text, "scylla-fixture-reviewer") || !strings.Contains(text, reviewNote) ||
						(item.NodeID == secondGate && laterGateAction == "reject") != strings.Contains(text, "Rejected by") {
						t.Fatalf("wrong authenticated decision at %s", item.NodeID)
					}
				}
			}
			if !slices.Equal(decisions, wantDecisions) {
				t.Fatalf("approval history differs: %v", decisions)
			}
			var gateEvents []string
			for _, event := range final.Run.Events {
				if event.Type == "gate.approved" || event.Type == "gate.rejected" || event.Type == "gate.cancelled" {
					gateEvents = append(gateEvents, event.NodeID+":"+event.Type)
				}
			}
			wantEvents := []string{"gate:gate.approved"}
			switch laterGateAction {
			case "approve":
				wantEvents = append(wantEvents, secondGate+":gate.approved", finalGate+":gate.approved")
			case "reject":
				wantEvents = append(wantEvents, secondGate+":gate.rejected")
			case "cancel":
				wantEvents = append(wantEvents, secondGate+":gate.cancelled")
			}
			if !slices.Equal(gateEvents, wantEvents) {
				t.Fatalf("approval event order differs: %v", gateEvents)
			}
			if want != "succeeded" {
				if final.Run.Nodes[secondGate].Status != want || final.Run.Nodes[secondGate].Approval != nil ||
					final.Run.Nodes["finish"].Attempt != 0 || final.Run.Nodes[finalGate].Status != "pending" {
					t.Fatal("second gate did not stop its successors")
				}
				awaitMongoWorkbench(t, ctx, "later stop reaches the original Hub task", func() bool {
					result := hub.submit()
					return result.RunID == receipt.RunID && result.TaskID == receipt.TaskID && result.Key == receipt.Key && result.Status == want
				})
				if data, err := os.ReadFile(hub.checklist); err != nil || string(data) != mongoWorkbenchChecklist {
					t.Fatal("unsuccessful later gate changed the original Hub checklist")
				}
				workspace := filepath.Join(filepath.Dir(runner.logPath), "workspace", "runs", run.ID, "workspace")
				if _, err := os.Stat(workspace); !os.IsNotExist(err) {
					t.Fatalf("dispatch settled before cleanup of the original workspace: %v", err)
				}
				return
			}
		}
		if chainAction != "approve" {
			if intermediate {
				assertSuccessorsPending(final.Run)
			}
			awaitMongoWorkbench(t, ctx, "non-success reaches original Hub task", func() bool {
				result := hub.submit()
				return result.RunID == receipt.RunID && result.TaskID == receipt.TaskID && result.Key == receipt.Key && result.Status == want
			})
			if data, err := os.ReadFile(hub.checklist); err != nil || string(data) != mongoWorkbenchChecklist {
				t.Fatal("unsuccessful gate changed checklist")
			}
			gate := final.Run.Nodes["gate"]
			if gate.Status != want || gate.Approval != nil || gate.Attempt != 1 {
				t.Fatal("non-approved gate recorded an approval")
			}
			if chainAction == "reject" {
				if len(final.Run.Artifacts) != initialArtifacts+1 || final.Run.Artifacts[initialArtifacts].NodeID != "gate" {
					t.Fatal("missing rejection decision")
				}
				var body string
				call(reviewURL, http.MethodGet, path+"/artifacts/"+url.PathEscape(final.Run.Artifacts[initialArtifacts].ID), nil, viewer, http.StatusOK, &body)
				if !strings.Contains(body, "Rejected by") || !strings.Contains(body, reviewNote) || !strings.Contains(body, "scylla-fixture-reviewer") {
					t.Fatal("missing authenticated rejection")
				}
			} else if len(final.Run.Artifacts) != initialArtifacts {
				t.Fatal("cancel generated a decision")
			}
			return
		}
	} else {
		call(reviewURL, http.MethodPost, path+"/approve", decision, reviewer, http.StatusOK, nil)
	}
	call(base, http.MethodPost, path+"/approve", decision, reviewer, http.StatusConflict, nil)
	hub.verifyReviewedChecklist(receipt.RunID, receipt.Key)
	call(reviewURL, http.MethodGet, lookup, nil, viewer, http.StatusOK, &byKey)
	if byKey.ID != receipt.RunID || !byKey.Settled {
		t.Fatalf("Hub received a different or unsettled execution: %+v", byKey)
	}
	call(reviewURL, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
	if run.Status != "succeeded" || run.Nodes["gate"] == nil || run.Nodes["gate"].Approval == nil || run.Nodes["gate"].Approval.UserID != reviewerID ||
		run.ExecutionContext.ExecutionRunnerID != runnerID {
		t.Fatal("the original run did not retain its authenticated decision and assigned Runner")
	}
	var decisionFile string
	for _, item := range run.Artifacts {
		if item.NodeID == "gate" && item.Name == "decision" {
			if decisionFile != "" {
				t.Fatal("the same gate created multiple approval artifacts")
			}
			decisionFile = item.ID
		}
	}
	if decisionFile == "" {
		t.Fatal("the completed run did not retain its approval artifact")
	}
	var decisionText string
	call(reviewURL, http.MethodGet, path+"/artifacts/"+url.PathEscape(decisionFile), nil, viewer, http.StatusOK, &decisionText)
	if !strings.Contains(decisionText, reviewNote) || !strings.Contains(decisionText, "scylla-fixture-reviewer") {
		t.Fatal("approval artifact omitted its authenticated reviewer or note")
	}
	assertArtifact()
	settledScript, found := tasks.RunnerTask(taskID)
	if !found || settledScript.Attempt != scriptAttempt.Attempt || settledScript.Status != scriptAttempt.Status || settledScript.StartedAt == nil ||
		!settledScript.StartedAt.Equal(*scriptAttempt.StartedAt) {
		t.Fatal("the replacement Worker did not preserve the original Runner script attempt")
	}
	workspace := filepath.Join(filepath.Dir(runner.logPath), "workspace", "runs", run.ID, "workspace")
	if _, err := os.Stat(workspace); !os.IsNotExist(err) {
		t.Fatalf("dispatch settled before cleanup of the original workspace: %v", err)
	}
	t.Logf("real Scylla API, Worker and native Runner approved run %s for original Hub task %s via dispatch key %s", run.ID, hub.taskID, receipt.Key)

	if chainAction != "" {
		return
	}
	t.Run("active_cancellation", func(t *testing.T) {
		var sessionCapabilities struct {
			RunCancellationMode          string
			ActiveRunCancellationEnabled bool
		}
		call(reviewURL, http.MethodGet, "/api/auth/current", nil, reviewer, http.StatusOK, &sessionCapabilities)
		if sessionCapabilities.RunCancellationMode != "unstarted" || !sessionCapabilities.ActiveRunCancellationEnabled {
			t.Fatal("execution session did not preserve queued cancellation and advertise active cancellation")
		}
		const cancelWorkflow = "scylla-active-cancel-flow"
		call(base, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{
			ID: cancelWorkflow, Name: "Cancel a live Runner script", ProjectID: projectID, SandboxProfileID: sandboxID,
			Nodes: []domain.WorkflowNode{{ID: "script", Name: "Long-running script", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
				Script: "printf 'started\n' > started\nwhile [ ! -f allow-success ]; do /bin/sleep 0.05; done\n"}},
		}, owner, http.StatusOK, nil)
		call(base, http.MethodPost, "/api/workflows/"+cancelWorkflow+"/publish", nil, owner, http.StatusOK, nil)
		cancelHub := launchMongoWorkbenchHub(t, ctx, hubBin, base, projectID, cancelWorkflow, runnerID, platformToken.Token)
		var linked mongoWorkbenchHubDispatch
		awaitMongoWorkbench(t, ctx, "second Hub task creates its own bound execution", func() bool {
			linked = cancelHub.submit()
			return linked.RunID != "" && linked.TaskID == cancelHub.taskID && linked.Key != ""
		})
		activePath := "/api/runs/" + linked.RunID
		activeWorkspace := filepath.Join(filepath.Dir(runner.logPath), "workspace", "runs", linked.RunID, "workspace")
		activeTaskID, err := scylladb.FixedNativeScriptTaskID(linked.RunID, "script", 1)
		if err != nil {
			t.Fatal(err)
		}
		var started domain.RunnerTask
		awaitMongoWorkbench(t, ctx, "original Runner process writes its startup marker", func() bool {
			worker.requireRunning(t)
			runner.requireRunning(t)
			var found bool
			started, found = tasks.RunnerTask(activeTaskID)
			body, err := os.ReadFile(filepath.Join(activeWorkspace, "started"))
			return found && started.Status == domain.RunnerTaskRunning && started.Attempt == 1 &&
				started.StartedAt != nil && err == nil && string(body) == "started\n"
		})
		var writerControls, viewerControls struct{ AllowedActions []string }
		call(reviewURL, http.MethodGet, activePath+"/control", nil, reviewer, http.StatusOK, &writerControls)
		call(reviewURL, http.MethodGet, activePath+"/control", nil, viewer, http.StatusOK, &viewerControls)
		if !slices.Contains(writerControls.AllowedActions, "runs_cancel") || slices.Contains(viewerControls.AllowedActions, "runs_cancel") {
			t.Fatalf("active cancellation controls disagree with project permissions: writer=%v viewer=%v", writerControls.AllowedActions, viewerControls.AllowedActions)
		}
		call(reviewURL, http.MethodPost, activePath+"/cancel", nil, viewer, http.StatusForbidden, nil)
		browserAccounts := map[string]string{"OWNER": reviewer.Value, "VIEWER": viewer.Value}
		if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
			verifyFixedExecutionBrowserControls(t, ctx, reviewURL, "active-cancel-controls", projectID, linked.RunID, browserAccounts)
		}
		worker.stop()
		cancelHub.command("dispatch-reconcile", "-url", cancelHub.url, "-project", "demo",
			"-request-id", "mongo-workbench-dispatch", "-action", "cancel", "-control-request-id", "cancel-original-live-run")
		activeLookup := "/api/runs/by-dispatch-key/" + url.PathEscape(linked.Key) + "?projectId=" + url.QueryEscape(projectID)
		type cancelSnapshot struct {
			ID              string `json:"id"`
			Status          string `json:"status"`
			CancelRequested bool   `json:"cancelRequested"`
			Settled         bool   `json:"dispatchSettled"`
		}
		var observed cancelSnapshot
		awaitMongoWorkbench(t, ctx, "Hub cancellation remains unsettled while no Worker can reconcile", func() bool {
			call(reviewURL, http.MethodGet, activeLookup, nil, viewer, http.StatusOK, &observed)
			return observed.ID == linked.RunID && observed.Status == "running" && observed.CancelRequested && !observed.Settled
		})
		if during := cancelHub.submit(); during.RunID != linked.RunID || during.Key != linked.Key || during.Status != "running" {
			t.Fatalf("Hub released or retargeted the execution before settlement: %+v", during)
		}
		if _, err := os.Stat(activeWorkspace); err != nil {
			t.Fatalf("original workspace disappeared before the Worker confirmed cleanup: %v", err)
		}
		if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
			verifyFixedExecutionBrowserControls(t, ctx, reviewURL, "active-cancel-pending", projectID, linked.RunID, browserAccounts)
		}
		worker = startMongoFixtureProcess(t, root, "scylla-cancel-successor", executionBin, env,
			"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
		awaitMongoWorkbench(t, ctx, "replacement Worker projects original Runner stop and cleans its workspace", func() bool {
			worker.requireRunning(t)
			runner.requireRunning(t)
			call(reviewURL, http.MethodGet, activeLookup, nil, viewer, http.StatusOK, &observed)
			return observed.Status == "cancelled" && observed.Settled
		})
		stopped, found := tasks.RunnerTask(activeTaskID)
		if observed.ID != linked.RunID || observed.CancelRequested || !found ||
			stopped.Status != domain.RunnerTaskCanceled || stopped.Attempt != 1 ||
			stopped.StartedAt == nil || !stopped.StartedAt.Equal(*started.StartedAt) || stopped.CompletedAt == nil ||
			stopped.Outputs == nil || !domain.ValidRunnerWorkspaceIdentity(stopped.Outputs.WorkspaceIdentity) {
			t.Fatal("settled run did not preserve the original Runner stop and workspace receipt")
		}
		if _, err := os.Stat(activeWorkspace); !os.IsNotExist(err) {
			t.Fatalf("cancelled run settled before the original workspace was removed: %v", err)
		}
		call(reviewURL, http.MethodPost, activePath+"/cancel", nil, reviewer, http.StatusOK, nil)
		awaitMongoWorkbench(t, ctx, "settled cancellation returns to the original Hub task", func() bool {
			result := cancelHub.submit()
			return result.Status == "cancelled" && result.RunID == linked.RunID && result.Key == linked.Key && result.TaskID == cancelHub.taskID
		})
		var hubTask struct{ Status string }
		cancelHub.request(http.MethodGet, "/projects/demo/tasks/"+cancelHub.taskID, cancelHub.ownerToken, nil, &hubTask)
		if hubTask.Status != "blocked" {
			t.Fatalf("Hub task status after Runner cancellation = %q, want blocked", hubTask.Status)
		}
		if body, err := os.ReadFile(cancelHub.checklist); err != nil || string(body) != mongoWorkbenchChecklist {
			t.Fatalf("cancelled execution modified the original tasks.md: %v", err)
		}
		t.Logf("true Runner cancellation retained %s for Hub task %s and remained unsettled until its replacement Worker cleaned the workspace", linked.RunID, cancelHub.taskID)
	})
}

func verifyScyllaBinaryIssueClosure(t *testing.T, ctx context.Context, base, peer, projectID string,
	member, viewer, outsider *http.Cookie, memberID int64,
) {
	t.Helper()
	call := mongoExecutionHTTPCall(t, ctx)
	var current struct {
		IssueClosureEnabled  bool `json:"issueClosureEnabled"`
		IssueDispatchEnabled bool `json:"issueDispatchEnabled"`
		IssueDeletionEnabled bool `json:"issueDeletionEnabled"`
	}
	call(peer, http.MethodGet, "/api/auth/current", nil, member, http.StatusOK, &current)
	if !current.IssueClosureEnabled || !current.IssueDispatchEnabled || !current.IssueDeletionEnabled {
		t.Fatal("packaged Scylla API did not advertise its exact Issue capabilities")
	}
	var created issueDeletionView
	call(base, http.MethodPost, "/api/issues", domain.Issue{ProjectID: projectID, Title: "Packaged Scylla Issue closure"}, member, http.StatusOK, &created)
	if created.ID == "" || !created.ClosureAllowed {
		t.Fatal("the writer API did not create an open Issue")
	}
	path := "/api/issues/" + url.PathEscape(created.ID)
	readIssue := func(base string, actor *http.Cookie) issueDeletionView {
		t.Helper()
		var detail struct {
			Issue issueDeletionView `json:"issue"`
		}
		call(base, http.MethodGet, path, nil, actor, http.StatusOK, &detail)
		return detail.Issue
	}
	call(peer, http.MethodPost, path+"/close", nil, viewer, http.StatusForbidden, nil)
	call(peer, http.MethodGet, path, nil, outsider, http.StatusForbidden, nil)
	call(base, http.MethodPost, path+"/close", nil, member, http.StatusOK, nil)
	closed := readIssue(peer, viewer)
	if closed.ID != created.ID || closed.ProjectID != projectID || closed.Status != "closed" || closed.CloseSource != "manual" ||
		closed.ClosureAllowed || !closed.ReopenAllowed || closed.CompletedAt.IsZero() || len(closed.Operations) != len(created.Operations)+1 {
		t.Fatalf("peer close proof for %s returned id=%q project=%q status=%q source=%q close=%t reopen=%t operations=%d",
			created.ID, closed.ID, closed.ProjectID, closed.Status, closed.CloseSource, closed.ClosureAllowed, closed.ReopenAllowed, len(closed.Operations))
	}
	if operation := closed.Operations[len(closed.Operations)-1]; operation.Action != "close" || operation.ActorUserID != memberID {
		t.Fatalf("peer close proof recorded action=%q actor=%d, expected close by %d", operation.Action, operation.ActorUserID, memberID)
	}
	call(peer, http.MethodPost, path+"/reopen", nil, member, http.StatusOK, nil)
	reopened := readIssue(base, member)
	if reopened.ID != created.ID || reopened.Status != "todo" || reopened.CloseSource != "" || !reopened.ClosureAllowed || reopened.ReopenAllowed ||
		!reopened.CompletedAt.IsZero() || len(reopened.Operations) != len(closed.Operations)+1 {
		t.Fatalf("writer reopen proof for %s returned id=%q status=%q source=%q close=%t reopen=%t operations=%d",
			created.ID, reopened.ID, reopened.Status, reopened.CloseSource, reopened.ClosureAllowed, reopened.ReopenAllowed, len(reopened.Operations))
	}
	if operation := reopened.Operations[len(reopened.Operations)-1]; operation.Action != "reopen" || operation.ActorUserID != memberID {
		t.Fatalf("writer reopen proof recorded action=%q actor=%d, expected reopen by %d", operation.Action, operation.ActorUserID, memberID)
	}
	t.Logf("two packaged Scylla APIs closed and reopened Issue %s for member %d", created.ID, memberID)
}
