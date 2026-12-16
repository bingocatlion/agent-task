// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func addTestChain(run *domain.Run) {
	first := run.WorkflowSnapshot.Nodes[0]
	run.WorkflowSnapshot.Nodes = []domain.WorkflowNode{
		{ID: "last", Type: "script", Script: "printf done"},
		first,
		{ID: "next", Type: "script", Script: "printf verified"},
	}
	run.WorkflowSnapshot.Edges = []domain.WorkflowEdge{{Source: "next", Target: "last", When: "success"}, {Source: first.ID, Target: "next"}}
	for _, id := range []string{"next", "last"} {
		run.Nodes[id] = &domain.NodeRun{NodeID: id, Status: "pending"}
	}
}

func TestNativeChainShapeAndEnvelope(t *testing.T) {
	makeRun := func() domain.Run {
		run, d := projectAutoProposal("chain-shape", 8, false)
		run.ID, _ = RunIDForDispatch(d.ProjectID, d.DispatchKey)
		addTestChain(&run)
		return run
	}
	run := makeRun()
	task, err := BuildFixedNativeScriptTask(run)
	if err != nil || task.NodeID != run.WorkflowSnapshot.Nodes[1].ID || task.Action != "" {
		t.Fatalf("first stage: %v", err)
	}
	for _, change := range []func(*domain.Run){
		func(r *domain.Run) { r.WorkflowSnapshot.Nodes[0].Script = strings.Repeat("x", 129<<10) },
		func(r *domain.Run) {
			r.WorkflowSnapshot.Nodes[0].ArtifactOutputs = []domain.ArtifactContract{{Name: "invalid", Path: "../outside"}}
		},
		func(r *domain.Run) { r.WorkflowSnapshot.Edges[0].Source = r.WorkflowSnapshot.Nodes[1].ID },
		func(r *domain.Run) { r.WorkflowSnapshot.Edges[0].Target = r.WorkflowSnapshot.Nodes[1].ID },
		func(r *domain.Run) { r.WorkflowSnapshot.Edges[0].When = "failure" },
		func(r *domain.Run) { r.WorkflowSnapshot.Nodes[0].Type = "approval" },
		func(r *domain.Run) { r.ExecutionContext.ExecutionPool = domain.ExecutionPoolProjectAuto },
		func(r *domain.Run) { r.Repository.RepositoryID = "repo" },
	} {
		invalid := makeRun()
		change(&invalid)
		if ValidateFixedNativeWorkflow(invalid) == nil {
			t.Fatal("API accepted invalid chain")
		}
		if _, err := BuildFixedNativeScriptTask(invalid); err == nil {
			t.Fatal("Worker accepted invalid chain")
		}
	}
	e := fixedNativeScriptEvidence{TaskID: task.ID, NodeID: task.NodeID, RunnerID: task.RunnerID}
	raw, err := encodeFixedNativeScriptEvidence(e)
	if err != nil || !strings.Contains(string(raw), `"version":3`) {
		t.Fatal("unversioned chain")
	}
	var legacy fixedNativeScriptEvidence
	if json.Unmarshal(raw, &legacy) != nil || legacy.TaskID != "" {
		t.Fatal("legacy reader could rewrite chain")
	}
	plain, _ := json.Marshal(e)
	if _, err := readFixedNativeScriptEvidence(plain); err == nil {
		t.Fatal("unwrapped chain accepted")
	}
	if _, _, err := scyllaReverseScriptSpans(e); err == nil {
		t.Fatal("lossy reverse conversion accepted")
	}
	e.IntermediateGate = true
	raw, err = encodeFixedNativeScriptEvidence(e)
	if err != nil || !strings.Contains(string(raw), `"version":4`) {
		t.Fatal("missing intermediate gate evidence version")
	}
	recovered, err := readFixedNativeScriptEvidence(raw)
	if err != nil || !recovered.IntermediateGate || recovered.TaskID != task.ID {
		t.Fatalf("intermediate evidence round trip: %v", err)
	}
	if _, err := readFixedNativeScriptEvidence([]byte(strings.Replace(string(raw), `"version":4`, `"version":3`, 1))); err == nil {
		t.Fatal("legacy chain version accepted intermediate gate evidence")
	}
}

func TestNativeGitChainCheckoutOnlyOnFirstStage(t *testing.T) {
	run := scyllaRunFixture("git-chain-project")
	id, err := RunIDForDispatch(run.ExecutionContext.ProjectID, "git-chain")
	if err != nil {
		t.Fatal(err)
	}
	run.ID, run.ExecutionContext.RunID = id, id
	run.WorkflowSnapshot.Status = "published"
	run.WorkflowSnapshot.SandboxSnapshot = domain.RunnerSandbox(domain.SandboxProfile{ID: "native", Name: "Native", Driver: domain.SandboxDriverNative})
	run.WorkflowSnapshot.Nodes[0].Type, run.WorkflowSnapshot.Nodes[0].Script = "script", "cat checkout/proof.txt"
	repo := domain.RepositoryContext{RepositoryID: "project-repo", Name: "Checkout", Provider: domain.RepositoryProviderHTTPS,
		CloneURL: "https://git.example.invalid/owner/repo.git", BaseBranch: "review-base", DefaultBranch: "review-base",
		WorkBranch: "feature/mantis-frozen", WorkspaceDir: "checkout"}
	run.Repository, run.Repositories = repo, []domain.RepositoryContext{repo}
	addTestChain(&run)

	first, err := BuildFixedNativeScriptTask(run)
	if err != nil {
		t.Fatal(err)
	}
	frozen, err := fixedNativeGitRepositories(run)
	if err != nil || len(frozen) != 1 || first.Invocation == nil || !first.Invocation.VerifiedGitHTTPS ||
		first.Invocation.GitHTTPUserID != run.ExecutionContext.ResponsibleUserID ||
		len(first.Invocation.Repositories) != 1 || first.Invocation.Repositories[0] != frozen[0] {
		t.Fatalf("first stage lost its frozen verified checkout: %v", err)
	}
	nodes, _, err := nativeChain(run)
	if err != nil {
		t.Fatal(err)
	}
	identity := strings.Repeat("1", 64)
	for i, node := range nodes[1:] {
		task, err := chainTask(run, node, i+1, identity)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := encodeTaskInput(task)
		if err != nil || task.Action != domain.RunnerTaskActionContinueScript || task.Workspace != first.Workspace ||
			task.ExpectedWorkspaceIdentity != identity || !task.Invocation.RequireWorkspaceIdentity ||
			task.Invocation.VerifiedGitHTTPS || task.Invocation.GitHTTPUserID != 0 || len(task.Invocation.Repositories) != 0 ||
			strings.Contains(string(payload), repo.CloneURL) || !strings.Contains(task.Command, repo.WorkBranch) {
			t.Fatalf("continuation %q lost its original workspace or gained checkout authority: %v", node.ID, err)
		}
		task.Invocation.VerifiedGitHTTPS = true
		task.Invocation.GitHTTPUserID = first.Invocation.GitHTTPUserID
		task.Invocation.Repositories = first.Invocation.Repositories
		if _, err := encodeTaskInput(task); !errors.Is(err, ErrRunnerTaskUnsupported) {
			t.Fatalf("continuation %q could queue a fresh checkout: %v", node.ID, err)
		}
	}
	repo.CloneURL = "http://git.example.invalid/owner/repo.git"
	run.Repository, run.Repositories[0] = repo, repo
	if err := ValidateFixedNativeWorkflow(run); !errors.Is(err, ErrFixedNativeScriptUnsupported) {
		t.Fatalf("chain admitted invalid frozen checkout coordinates: %v", err)
	}
}

func TestScyllaExecutionFixedNativeChainStopsAndRetainsWorkspace(t *testing.T) {
	for _, outcome := range []string{"cancelled", "failed", "succeeded"} {
		t.Run(outcome, func(t *testing.T) {
			f := testNativeWorkflowFixture(t, "native-chain-"+outcome, nil, "", false, func(base coordinatorFixture, run *domain.Run) {
				addTestChain(run)
				_, d := coordinatorRun("chain-old-runner", base.actor)
				if _, created, err := base.first.Submit(base.ctx, *run, d); !errors.Is(err, ErrFixedNativeScriptUnsupported) || created {
					t.Fatalf("old Runner admitted: %t %v", created, err)
				}
				cancellationHeartbeat(t, fixedNativeScriptFixture{coordinatorFixture: base}, domain.RunnerVersionBoundScriptChain)
			})
			run, blob, identity := finishApprovalScript(t, f)
			if run.Status != "running" || run.OwnerInstanceID != f.fence.WorkerID || run.Nodes["next"].Status != "running" {
				t.Fatal("lost active lease at stage transition")
			}
			f.ticket(t, run, FixedAdmissionHeld)
			for _, node := range []string{"next", "last"} {
				intent, found, err := f.peer.runs.ReadFixedNativeScript(f.ctx, run.ID)
				if err != nil || !found || intent.Task.NodeID != node || intent.Task.ExpectedWorkspaceIdentity != identity || intent.NodeAttempt != 1 {
					t.Fatalf("recover successor %s: %v", node, err)
				}
				if outcome == "cancelled" {
					if err := f.peer.CancelForProject(f.ctx, run.ID, coordinatorProject); err != nil {
						t.Fatal(err)
					}
				} else {
					cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptCancellation)
					if err := f.peerTasks.PutRunnerTask(intent.Task); err == nil {
						t.Fatal("downgrade allowed continuation")
					}
					cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptChain)
					if err := f.peerTasks.PutRunnerTask(intent.Task); err != nil {
						t.Fatal(err)
					}
					claimed, ok, err := f.firstTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
					if err != nil || !ok || claimed.ID != intent.Task.ID {
						t.Fatalf("claim: %v", err)
					}
					if err := f.firstTasks.StartRunnerTask(claimed.ID, coordinatorRunner, 1, time.Now()); err != nil {
						t.Fatal(err)
					}
					exit, status := 0, domain.RunnerTaskSuccess
					if outcome == "failed" {
						exit, status = 1, domain.RunnerTaskFailed
					}
					if err := f.firstTasks.CompleteRunnerTask(claimed.ID, coordinatorRunner, 1, status, &exit, "", "", nil, &domain.RunnerTaskOutputs{WorkspaceIdentity: identity}, time.Now()); err != nil {
						t.Fatal(err)
					}
				}
				run, err = f.peer.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.peerTasks, f.peerBlobs)
				if err != nil {
					t.Fatal(err)
				}
				if outcome != "succeeded" {
					break
				}
			}
			if run.Status != outcome || len(run.Artifacts) != 1 || run.Artifacts[0].BlobID != blob.ID || outcome != "succeeded" && run.Nodes["last"].Attempt != 0 {
				t.Fatalf("invalid terminal chain %s", run.Status)
			}
			if released, err := f.peer.ReleaseNeverLeasedCancellation(f.ctx, run.ID); err != nil || released {
				t.Fatalf("workspace bypassed cleanup: %v", err)
			}
			cleanup, err := f.first.PrepareNativeWorkspaceCleanup(f.ctx, run.ID, f.firstTasks)
			if err != nil || cleanup.ExpectedWorkspaceIdentity != identity {
				t.Fatalf("lost cleanup identity: %v", err)
			}
			f.ticket(t, run, FixedAdmissionHeld)
		})
	}
}

func TestNativeChainGateShape(t *testing.T) {
	proposal := func() domain.Run {
		run, d := projectAutoProposal("chain-terminal-gate", 8, false)
		run.ID, _ = RunIDForDispatch(d.ProjectID, d.DispatchKey)
		addTestChain(&run)
		w := &run.WorkflowSnapshot
		w.Nodes = append([]domain.WorkflowNode{{ID: "review", Type: "approval"}}, w.Nodes...)
		w.Edges = append(w.Edges, domain.WorkflowEdge{Source: "last", Target: "review", When: "success"})
		run.Nodes["review"] = &domain.NodeRun{NodeID: "review", Status: "pending"}
		return run
	}
	run := proposal()
	scripts, gates, err := nativeChain(run)
	if err != nil || len(scripts) != 3 || scripts[2].ID != "last" || len(gates) != 1 || gates[0].ID != "review" || gates[0].after != 3 || ValidateFixedNativeWorkflow(run) != nil {
		t.Fatalf("valid out-of-order gate: %v", err)
	}
	middle := proposal()
	w := &middle.WorkflowSnapshot
	w.Edges[0].Target = "review"
	w.Edges[2].Source = "review"
	w.Edges[2].Target = "last"
	scripts, gates, err = nativeChain(middle)
	if err != nil || len(scripts) != 3 || scripts[2].ID != "last" || len(gates) != 1 || gates[0].ID != "review" || gates[0].after != 2 || ValidateFixedNativeWorkflow(middle) != nil {
		t.Fatalf("valid intermediate gate: %v", err)
	}
	for name, mutate := range map[string]func(*domain.WorkflowDefinition){
		"initial": func(w *domain.WorkflowDefinition) {
			w.Edges[2].Source = "review"
			w.Edges[2].Target = w.Nodes[2].ID
		},
		"rework":   func(w *domain.WorkflowDefinition) { w.Nodes[0].RejectTo = "last" },
		"retries":  func(w *domain.WorkflowDefinition) { w.Nodes[0].MaxAttempts = 2 },
		"script":   func(w *domain.WorkflowDefinition) { w.Nodes[0].Script = "true" },
		"failure":  func(w *domain.WorkflowDefinition) { w.Edges[2].When = "failure" },
		"multiple": func(w *domain.WorkflowDefinition) { w.Nodes[1] = domain.WorkflowNode{ID: "last", Type: "approval"} },
	} {
		invalid := proposal()
		mutate(&invalid.WorkflowSnapshot)
		if ValidateFixedNativeWorkflow(invalid) == nil {
			t.Errorf("admitted invalid chain gate: %s", name)
		}
	}
}

func TestScyllaExecutionFixedNativeIntermediateApprovalFencesResume(t *testing.T) {
	const gateID = "review"
	f := testNativeWorkflowFixture(t, "native-intermediate-fences", nil, gateID, false, func(base coordinatorFixture, run *domain.Run) {
		cancellationHeartbeat(t, fixedNativeScriptFixture{coordinatorFixture: base}, domain.RunnerVersionBoundScriptChain)
		run.WorkflowSnapshot.Nodes = append(run.WorkflowSnapshot.Nodes, domain.WorkflowNode{ID: "after", Type: "script", Script: "printf done"})
		run.WorkflowSnapshot.Edges = append(run.WorkflowSnapshot.Edges, domain.WorkflowEdge{Source: gateID, Target: "after"})
		run.Nodes["after"] = &domain.NodeRun{NodeID: "after", Status: "pending"}
	})
	waiting, _, identity := finishApprovalScript(t, f)
	if waiting.Status != "waiting" || !freshChainNode(waiting.Nodes["after"]) || waiting.Nodes[gateID].Attempt != 1 ||
		waiting.OwnerInstanceID != "" || !waiting.LeaseUntil.IsZero() {
		t.Fatal("completed predecessor did not detach at its approval")
	}
	nextTaskID, err := nativeChainID(waiting.ID, "after", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, found := f.peerTasks.RunnerTask(nextTaskID); found {
		t.Fatal("successor task was published before approval")
	}
	if _, err := f.peer.runs.TakeoverFixedWorkerLease(f.ctx, f.fence.FirstClaim, f.fence.Generation, "script-worker-b", time.Minute, newFixedRunTestOp(t)); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("waiting gate authorized a Worker takeover: %v", err)
	}
	actor := FixedNativeApprovalActor{UserID: f.actor, Login: "fixed-admission-actor"}
	decision := domain.HumanDecision{NodeID: gateID, Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
	approved, err := f.peer.runs.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, actor, f.peerBlobs)
	if err != nil || approved.Status != "running" || approved.Generation != waiting.Generation || approved.Nodes[gateID].Approval == nil ||
		approved.Nodes["after"].Status != "running" || approved.Nodes["after"].Attempt != 1 {
		t.Fatalf("approval did not commit a detached successor intent: %v", err)
	}
	f.ticket(t, approved, FixedAdmissionHeld)
	if _, err := f.first.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.firstTasks, f.firstBlobs); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("preapproval Worker fence survived approval: %v", err)
	}
	if _, err := f.first.runs.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, actor, f.firstBlobs); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("replayed approval: %v", err)
	}
	stage, found, err := f.first.runs.ReadFixedNativeScript(f.ctx, waiting.ID)
	if err != nil || !found || stage.Task.ID != nextTaskID || stage.Task.ExpectedWorkspaceIdentity != identity || stage.NodeAttempt != 1 {
		t.Fatalf("could not recover exact successor intent: %v", err)
	}
	if err := f.peerTasks.PutRunnerTask(stage.Task); !errors.Is(err, errNativeTaskNotEligible) {
		t.Fatalf("approval alone authorized publishing the successor: %v", err)
	}
	if err := f.peer.CancelForProject(f.ctx, waiting.ID, coordinatorProject); err != nil {
		t.Fatal(err)
	}
	worker, err := f.peer.runs.TakeoverFixedWorkerLease(f.ctx, f.fence.FirstClaim, f.fence.Generation, "script-worker-b", time.Minute, newFixedRunTestOp(t))
	if err != nil || !worker.Live || worker.Fence.Generation != f.fence.Generation+1 {
		t.Fatalf("approval did not authorize the successor Worker generation: %v", err)
	}
	cancelled, err := f.peer.runs.CompleteFixedNativeScript(f.ctx, worker.Fence, f.peerTasks, f.peerBlobs)
	if err != nil || cancelled.Status != "cancelled" || cancelled.Nodes[gateID].Approval == nil {
		t.Fatalf("cancellation during approval handoff lost the decision or the stop: %v", err)
	}
	if released, err := f.peer.ReleaseNeverLeasedCancellation(f.ctx, waiting.ID); err != nil || released {
		t.Fatalf("handoff cancellation bypassed the original workspace cleanup: %v", err)
	}
	cleanup, err := f.peer.PrepareNativeWorkspaceCleanup(f.ctx, waiting.ID, f.peerTasks)
	if err != nil || cleanup.ExpectedWorkspaceIdentity != identity {
		t.Fatalf("handoff cancellation lost the original workspace identity: %v", err)
	}
}

func nativeMultiGateProposal(t *testing.T) domain.Run {
	t.Helper()
	run, dispatch := projectAutoProposal("chain-multiple-gates", 8, false)
	var err error
	run.ID, err = RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil {
		t.Fatal(err)
	}
	addTestChain(&run)
	w := &run.WorkflowSnapshot
	for _, id := range []string{"review-first", "review-second", "review-final"} {
		w.Nodes = append([]domain.WorkflowNode{{ID: id, Type: "approval"}}, w.Nodes...)
		run.Nodes[id] = &domain.NodeRun{NodeID: id, Status: "pending"}
	}
	first := w.Edges[1].Source
	w.Edges = []domain.WorkflowEdge{
		{Source: "review-second", Target: "last", When: "success"},
		{Source: "last", Target: "review-final"},
		{Source: "review-first", Target: "next"},
		{Source: "next", Target: "review-second"},
		{Source: first, Target: "review-first"},
	}
	return run
}

func TestNativeChainMultiGateShape(t *testing.T) {
	run := nativeMultiGateProposal(t)
	scripts, gates, err := nativeChain(run)
	if err != nil || len(scripts) != 3 || len(gates) != 3 || gates.at(1).ID != "review-first" ||
		gates.at(2).ID != "review-second" || gates.at(3).ID != "review-final" || ValidateFixedNativeWorkflow(run) != nil {
		t.Fatalf("did not preserve ordered approval stages: %v", err)
	}
	for name, mutate := range map[string]func(*domain.Run){
		"initial gate": func(r *domain.Run) {
			w := &r.WorkflowSnapshot
			first := w.Edges[4].Source
			w.Edges[4].Source, w.Edges[4].Target, w.Edges[2].Source = "review-first", first, first
		},
		"adjacent gates": func(r *domain.Run) {
			w := &r.WorkflowSnapshot
			w.Edges[2].Target, w.Edges[3].Source, w.Edges[3].Target, w.Edges[0].Source = "review-second", "review-second", "next", "next"
		},
		"rework at later gate": func(r *domain.Run) { r.WorkflowSnapshot.Nodes[0].RejectTo = "last" },
		"extra edge": func(r *domain.Run) {
			r.WorkflowSnapshot.Edges = append(r.WorkflowSnapshot.Edges, domain.WorkflowEdge{Source: "next", Target: "last"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			invalid := nativeMultiGateProposal(t)
			mutate(&invalid)
			if err := ValidateFixedNativeWorkflow(invalid); !errors.Is(err, ErrFixedNativeScriptUnsupported) {
				t.Fatalf("ineligible chain accepted: %v", err)
			}
		})
	}
}

func nativeMultiGateProjection(t *testing.T) (runCommand, fixedNativeScriptEvidence, domain.RunnerTask) {
	t.Helper()
	run := nativeMultiGateProposal(t)
	nodes, gates, err := nativeChain(run)
	if err != nil {
		t.Fatal(err)
	}
	const identity = "1111111111111111111111111111111111111111111111111111111111111111"
	next, err := chainTask(run, nodes[0], 0, "")
	if err != nil {
		t.Fatal(err)
	}
	input, err := encodeTaskInput(next)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1700000000, 0).UTC()
	e := fixedNativeScriptEvidence{TaskID: next.ID, NodeID: next.NodeID, RunnerID: next.RunnerID,
		PreparedMS: start.UnixMilli(), Input: input, ChainApprovals: newNativeChainApprovals(len(nodes), gates)}
	run.UpdatedAt = start
	for i := 0; i < len(nodes)-1; i++ {
		now := start.Add(time.Duration(i+1) * time.Second)
		node := run.Nodes[e.NodeID]
		node.Status, node.Attempt, node.FinishedAt = "succeeded", 1, now
		e.StartedAttempt = 1
		e.Result = &fixedNativeScriptResult{RunnerAttempt: 1, TaskVersion: 3, TaskOperation: newFixedRunTestOp(t),
			WorkerID: "script-worker", Generation: i + 1, EventCursor: 2}
		digest := artifactDigest([]byte(e.TaskID))
		gate := fixedNativeApprovalEvidence{NodeID: gates[i].ID, TaskID: e.TaskID, Source: *e.Result, PendingMS: now.UnixMilli(), ResumeIdentity: identity,
			Decision: &fixedNativeApprovalDecision{Approver: domain.NodeApproval{UserID: 8, Login: "reviewer", Attempt: 1},
				Decided: now.UnixMilli(), Operation: newFixedRunTestOp(t), Authority: domain.ProjectRoleMember,
				Blob: domain.ArtifactBlob{ID: fixedNativeApprovalBlobPrefix + digest, SHA256: digest, Size: int64(len(e.TaskID))}}}
		gateNode := run.Nodes[gate.NodeID]
		gateNode.Status, gateNode.Attempt, gateNode.StartedAt, gateNode.FinishedAt, gateNode.Approval = "succeeded", 1, now, now, &gate.Decision.Approver
		run.Artifacts = append(run.Artifacts, gate.artifact(run.ID))
		retained := e
		retained.retainChainDecision(&gate)
		e, err = advanceNativeChain(&run, nodes, retained, identity, now)
		if err != nil {
			t.Fatal(err)
		}
	}
	run.Generation = 2
	command := runCommand{state: commandActive, run: run, nativeScript: &e,
		fixedAdmission:    &fixedRunAdmissionEvidence{Held: &FixedAdmissionTicket{RunnerID: e.RunnerID}},
		workerClaim:       &workerClaimEvidence{State: FixedWorkerClaimGranted},
		workerSurrenderID: e.lastPassedChainGate().Decision.Operation}
	task, err := e.task(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	return command, e, task
}

func TestNativeChainMultiGateEnvelopeAndFences(t *testing.T) {
	command, intent, task := nativeMultiGateProjection(t)
	raw, err := encodeFixedNativeScriptEvidence(intent)
	if err != nil || !strings.Contains(string(raw), `"version":5`) {
		t.Fatalf("missing multi-gate evidence version: %v", err)
	}
	for _, withGraph := range []bool{false, true} {
		recovered, err := decodeFixedNativeScriptEvidence(raw, command, withGraph)
		if err != nil || len(recovered.Prior) != 2 || len(recovered.ChainApprovals.Passed) != 2 {
			t.Fatalf("lost approval or Runner attempt (graph=%t): %v", withGraph, err)
		}
	}
	if _, err := readFixedNativeScriptEvidence([]byte(strings.Replace(string(raw), `"version":5`, `"version":4`, 1))); err == nil {
		t.Fatal("multi-gate plan accepted in a legacy envelope")
	}
	if _, err := readFixedNativeScriptEvidence([]byte(strings.Replace(string(raw), `"scriptCount":3`, `"scriptCount":3,"unexpected":true`, 1))); err == nil {
		t.Fatal("non-canonical multi-gate envelope accepted")
	}
	if matchesFixedNativeTaskInput(command, task.ID, task.RunnerID, task.NodeID, task.MaxAttempts, intent.Input) {
		t.Fatal("approval allowed the previous Worker generation to publish")
	}
	command.run.Generation++
	command.run.OwnerInstanceID = "replacement-worker"
	if !matchesFixedNativeTaskInput(command, task.ID, task.RunnerID, task.NodeID, task.MaxAttempts, intent.Input) {
		t.Fatal("replacement Worker cannot publish the exact continuation")
	}
	if matchesFixedNativeTaskInput(command, intent.Prior[1].TaskID, task.RunnerID, intent.Prior[1].NodeID, 1, intent.Prior[1].Input) {
		t.Fatal("previous Runner receipt unexpectedly became eligible")
	}
	earliest := intent.ChainApprovals.Passed[0]
	if found := command.chainDecision(earliest.NodeID, earliest.TaskID); found == nil || *found != *earliest.Decision ||
		command.chainDecision(earliest.NodeID, intent.Prior[1].TaskID) != nil {
		t.Fatal("ambiguous commit reconciliation did not bind the original gate and task")
	}
	for name, mutate := range map[string]func(*runCommand, *fixedNativeScriptEvidence){
		"skipped decision": func(_ *runCommand, e *fixedNativeScriptEvidence) {
			e.ChainApprovals.Passed = e.ChainApprovals.Passed[1:]
		},
		"shuffled decisions": func(_ *runCommand, e *fixedNativeScriptEvidence) {
			p := e.ChainApprovals.Passed
			p[0], p[1] = p[1], p[0]
		},
		"legacy proof mixed in":  func(_ *runCommand, e *fixedNativeScriptEvidence) { e.PassedGate = &e.ChainApprovals.Passed[0] },
		"contradictory decision": func(_ *runCommand, e *fixedNativeScriptEvidence) { e.ChainApprovals.Passed[0].Decision.Rejected = true },
		"viewer authority": func(_ *runCommand, e *fixedNativeScriptEvidence) {
			e.ChainApprovals.Passed[1].Decision.Authority = domain.ProjectRoleViewer
		},
		"forged workspace": func(_ *runCommand, e *fixedNativeScriptEvidence) {
			e.ChainApprovals.Passed[0].ResumeIdentity = strings.Repeat("2", 64)
		},
		"forged source generation": func(_ *runCommand, e *fixedNativeScriptEvidence) { e.ChainApprovals.Passed[1].Source.Generation-- },
		"reused decision operation": func(_ *runCommand, e *fixedNativeScriptEvidence) {
			e.ChainApprovals.Passed[1].Decision.Operation = e.ChainApprovals.Passed[0].Decision.Operation
		},
		"detached with wrong operation": func(c *runCommand, _ *fixedNativeScriptEvidence) { c.workerSurrenderID = newFixedRunTestOp(t) },
		"prior stage did not take over": func(_ *runCommand, e *fixedNativeScriptEvidence) {
			e.Prior[1].Result.Generation--
			e.ChainApprovals.Passed[1].Source = *e.Prior[1].Result
		},
		"wrong stage for current gate": func(c *runCommand, e *fixedNativeScriptEvidence) { c.nativeApproval = &e.ChainApprovals.Passed[0] },
	} {
		t.Run(name, func(t *testing.T) {
			command, evidence, _ := nativeMultiGateProjection(t)
			mutate(&command, &evidence)
			raw, err := encodeFixedNativeScriptEvidence(evidence)
			if err != nil {
				t.Fatal(err)
			}
			for _, withGraph := range []bool{false, true} {
				if _, err := decodeFixedNativeScriptEvidence(raw, command, withGraph); !errors.Is(err, ErrFixedNativeScriptConflict) {
					t.Fatalf("unsafe multi-gate evidence accepted (graph=%t): %v", withGraph, err)
				}
			}
		})
	}
}

func TestNativeChainMultiGateTerminalDecision(t *testing.T) {
	command, evidence, _ := nativeMultiGateProjection(t)
	run := &command.run
	run.Status, run.Generation = "waiting", 3
	now := time.UnixMilli(evidence.PreparedMS + 1000).UTC()
	evidence.StartedAttempt = 1
	evidence.Result = &fixedNativeScriptResult{RunnerAttempt: 1, TaskVersion: 3, TaskOperation: newFixedRunTestOp(t), WorkerID: "replacement-worker", Generation: run.Generation}
	run.Nodes[evidence.NodeID].Status = "succeeded"
	gate := &fixedNativeApprovalEvidence{NodeID: "review-final", TaskID: evidence.TaskID, Source: *evidence.Result, PendingMS: now.UnixMilli()}
	node := run.Nodes[gate.NodeID]
	node.Status, node.Attempt, node.StartedAt = "waiting_approval", 1, now
	command.nativeApproval, command.nativeScript = gate, &evidence
	check := func() {
		t.Helper()
		raw, err := encodeFixedNativeScriptEvidence(evidence)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := decodeFixedNativeScriptEvidence(raw, command, true); err != nil {
			t.Fatalf("terminal gate lost its preceding approvals: %v", err)
		}
		if err := validateFixedNativeApproval(command, true); err != nil {
			t.Fatalf("terminal gate invalid: %v", err)
		}
	}
	check()
	digest := artifactDigest([]byte(gate.TaskID))
	gate.Decision = &fixedNativeApprovalDecision{Approver: domain.NodeApproval{UserID: 8, Login: "reviewer", Attempt: 1},
		Decided: now.UnixMilli(), Operation: newFixedRunTestOp(t), Authority: domain.ProjectRoleMember,
		Blob: domain.ArtifactBlob{ID: fixedNativeApprovalBlobPrefix + digest, SHA256: digest, Size: int64(len(gate.TaskID))}}
	run.Status, node.Status, node.FinishedAt, node.Approval = "succeeded", "succeeded", now, &gate.Decision.Approver
	run.Artifacts = append(run.Artifacts, gate.artifact(run.ID))
	check()
	gate.ResumeIdentity = evidence.Identity
	if err := validateFixedNativeApproval(command, true); !errors.Is(err, ErrFixedNativeScriptConflict) {
		t.Fatalf("terminal gate could continue: %v", err)
	}
	gate.ResumeIdentity, command.nativeApproval = "", nil
	raw, err := encodeFixedNativeScriptEvidence(evidence)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeFixedNativeScriptEvidence(raw, command, true); !errors.Is(err, ErrFixedNativeScriptConflict) {
		t.Fatalf("succeeded without the final decision: %v", err)
	}
}
