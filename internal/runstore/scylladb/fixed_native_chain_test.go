// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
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

func TestNativeChainTerminalGateShape(t *testing.T) {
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
	scripts, gate, err := nativeChain(run)
	if err != nil || len(scripts) != 3 || scripts[2].ID != "last" || gate.ID != "review" || ValidateFixedNativeWorkflow(run) != nil {
		t.Fatalf("valid out-of-order gate: %v", err)
	}
	for name, mutate := range map[string]func(*domain.WorkflowDefinition){
		"middle": func(w *domain.WorkflowDefinition) {
			w.Edges[0].Target = "review"
			w.Edges[2].Source = "review"
			w.Edges[2].Target = "last"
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
