// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func finishApprovalScript(t *testing.T, f fixedNativeScriptFixture) (domain.Run, domain.ArtifactBlob, string) {
	t.Helper()
	return finishApprovalScriptAttempt(t, f, 1, "original execution result")
}

func finishApprovalScriptAttempt(t *testing.T, f fixedNativeScriptFixture, attempt int, output string) (domain.Run, domain.ArtifactBlob, string) {
	t.Helper()
	intent, err := f.first.runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.firstTasks.PutRunnerTask(intent.Task); err != nil {
		t.Fatal(err)
	}
	claimed, found, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !found || claimed.ID != f.task.ID || claimed.Attempt != 1 {
		t.Fatalf("claim native script: %t, %v", found, err)
	}
	if err := f.peerTasks.StartRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	blob, err := f.peerBlobs.SaveArtifactBlob(f.ctx, claimed.RunID, domain.RunnerOutputBlobID(claimed.ID, "report.txt", claimed.Attempt), strings.NewReader(output))
	if err != nil {
		t.Fatal(err)
	}
	identity := strings.Repeat("b", 64)
	outputs := &domain.RunnerTaskOutputs{WorkspaceIdentity: identity, FileBlobs: map[string]domain.ArtifactBlob{"report.txt": blob}}
	exit := 0
	if err := f.peerTasks.CompleteRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, domain.RunnerTaskSuccess,
		&exit, output, "", nil, outputs, time.Now()); err != nil {
		t.Fatal(err)
	}
	run, err := f.first.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.firstTasks, f.firstBlobs)
	if err != nil {
		t.Fatal(err)
	}
	if run.Nodes[claimed.NodeID].Output != output || len(run.Artifacts) != 2*attempt-1 || run.Artifacts[len(run.Artifacts)-1].SHA256 != blob.SHA256 ||
		run.Nodes[claimed.NodeID].Status != "succeeded" || run.Nodes[claimed.NodeID].Attempt != attempt {
		t.Fatalf("script receipt or artifact lost during projection: %+v", run)
	}
	return run, blob, identity
}

func TestScyllaExecutionFixedNativeApprovalFencesDecisionAndReleasesAfterCleanup(t *testing.T) {
	const approvalID = "terminal-review"
	f := testFixedNativeWorkflow(t, "native-approval-cas", nil, approvalID)
	waiting, output, identity := finishApprovalScript(t, f)
	approval := waiting.Nodes[approvalID]
	if waiting.Status != "waiting" || waiting.OwnerInstanceID != "" || !waiting.LeaseUntil.IsZero() ||
		approval.Status != "waiting_approval" || approval.Attempt != 1 || approval.ReworkCount != 0 || approval.Approval != nil {
		t.Fatalf("script completion did not publish a detached human gate: %+v", waiting)
	}
	f.ticket(t, waiting, FixedAdmissionHeld)
	if _, err := f.peer.runs.ValidateCurrentFixedWorkerLease(f.ctx, f.fence); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old Worker can advance a human gate: %v", err)
	}
	if _, err := f.peer.runs.TakeoverFixedWorkerLease(f.ctx, f.fence.FirstClaim, f.fence.Generation, "unexpected-takeover", time.Minute, newFixedRunTestOp(t)); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("new Worker can take over a waiting gate: %v", err)
	}
	if _, err := f.peer.PrepareNativeWorkspaceCleanup(f.ctx, waiting.ID, f.peerTasks); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("waiting gate authorized workspace cleanup: %v", err)
	}
	member := FixedNativeApprovalActor{UserID: f.actor, Login: "fixed-admission-actor"}
	owner := FixedNativeApprovalActor{UserID: f.owner, Login: "fixed-admission-owner"}
	outsider := FixedNativeApprovalActor{UserID: runnerAccount(t, f.peer.runners, "approval-outsider"), Login: "approval-outsider"}
	decision := domain.HumanDecision{NodeID: approvalID, Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1},
		Context: "请核对实际输出。\n保留这条审批记录。", Reason: "审批通过"}
	for _, test := range []struct {
		name, project string
		actor         *FixedNativeApprovalActor
		want          int
	}{
		{"member", coordinatorProject, &member, 1},
		{"owner", coordinatorProject, &owner, 1},
		{"other project", "another-project", &member, 0},
		{"outsider", coordinatorProject, &outsider, 0},
		{"no approval identity", coordinatorProject, nil, 0},
	} {
		page, err := f.peer.runs.ReadRunActionInboxPage(f.ctx, test.project, RunActionInboxApproval, RunActionInboxSeek{}, 1, test.actor,
			func(domain.Run) bool { return true })
		if err != nil || len(page.Items) != test.want {
			t.Fatalf("%s inbox gate = %+v, %v, want %d item", test.name, page, err, test.want)
		}
		if test.want == 1 {
			item := page.Items[0]
			if item.RunID != waiting.ID || item.ProjectID != coordinatorProject || item.NodeID != approvalID ||
				item.Expected == nil || *item.Expected != *decision.Expected || item.RunRevision != waiting.Revision {
				t.Fatalf("inbox lost the exact current gate: %+v", item)
			}
		}
	}
	if _, err := f.peer.runs.ApproveFixedNativeRun(f.ctx, waiting.ID, "another-project", decision, member, f.peerBlobs); !errors.Is(err, ErrFixedNativeApprovalScope) {
		t.Fatalf("cross-project approval: %v", err)
	}
	if _, err := f.peer.runs.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, outsider, f.peerBlobs); !errors.Is(err, ErrFixedNativeApprovalScope) {
		t.Fatalf("outsider approval: %v", err)
	}
	stale := decision
	stale.Expected = &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1, ReworkCount: 1}
	if _, err := f.peer.runs.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, stale, member, f.peerBlobs); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("stale approval expectation: %v", err)
	}
	before, err := f.peer.runs.readCommand(f.ctx, strings.TrimPrefix(waiting.ID, runIDPrefix))
	if err != nil || before.nativeApproval == nil || before.nativeApproval.Decision != nil || before.run.Revision != waiting.Revision {
		t.Fatalf("rejected requests changed gate evidence: %v", err)
	}
	type response struct {
		run domain.Run
		err error
	}
	responses := make(chan response, 2)
	try := func(r *RunsRepo, a FixedNativeApprovalActor, blobs *ArtifactsRepo) {
		run, err := r.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, a, blobs)
		responses <- response{run, err}
	}
	go try(f.first.runs, owner, f.firstBlobs)
	go try(f.peer.runs, member, f.peerBlobs)
	var approved domain.Run
	staleCount := 0
	for range 2 {
		res := <-responses
		switch {
		case res.err == nil:
			approved = res.run
		case errors.Is(res.err, runstore.ErrRunDecisionStale):
			staleCount++
		default:
			t.Fatalf("unexpected concurrent approval error: %v", res.err)
		}
	}
	if staleCount != 1 || approved.ID != waiting.ID || approved.Status != "succeeded" || approved.Generation != waiting.Generation ||
		approved.Revision != waiting.Revision+1 || approved.Nodes[approvalID].Approval == nil ||
		approved.Nodes[approvalID].Approval.Attempt != 1 || approved.ArtifactCount != 2 || len(approved.Artifacts) != 2 ||
		approved.Artifacts[0].BlobID != output.ID || approved.Artifacts[1].NodeID != approvalID ||
		approved.Events[len(approved.Events)-1].Type != "gate.approved" {
		t.Fatalf("concurrent approvals did not produce exactly one authoritative result: stale=%d run=%+v", staleCount, approved)
	}
	page, err := f.peer.runs.ReadRunActionInboxPage(f.ctx, coordinatorProject, RunActionInboxApproval, RunActionInboxSeek{}, 1, &owner,
		func(domain.Run) bool { return true })
	if err != nil || len(page.Items) != 0 {
		t.Fatalf("committed approval remained pending: %+v, %v", page, err)
	}
	artifact, reader, err := f.peerBlobs.OpenArtifactContent(f.ctx, approved.ID, approved.Artifacts[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(reader)
	if err := errors.Join(readErr, reader.Close()); err != nil || artifact.Path != "decision.md" ||
		!strings.Contains(string(data), decision.Context) || !strings.Contains(string(data), decision.Reason) ||
		!strings.Contains(string(data), approved.Nodes[approvalID].Approval.Login) {
		t.Fatalf("decision artifact omitted the human audit: %v", err)
	}
	if _, err := f.first.runs.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, owner, f.firstBlobs); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("repeat decision was accepted: %v", err)
	}
	f.ticket(t, approved, FixedAdmissionHeld)
	cleanup, err := f.first.PrepareNativeWorkspaceCleanup(f.ctx, approved.ID, f.firstTasks)
	if err != nil || cleanup.ExpectedWorkspaceIdentity != identity || cleanup.RunID != approved.ID || cleanup.ID == f.task.ID {
		t.Fatalf("approval did not authorize cleanup of the exact workspace: %v", err)
	}
	if _, err := f.peer.ReleaseNativeWorkspaceReservation(f.ctx, approved.ID); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("release accepted before cleanup receipt: %v", err)
	}
	claim, found, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !found || claim.ID != cleanup.ID {
		t.Fatalf("claim cleanup: %t, %v", found, err)
	}
	if err := f.peerTasks.StartRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	exit := 0
	if err := f.peerTasks.CompleteRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, domain.RunnerTaskSuccess, &exit, "", "", nil,
		&domain.RunnerTaskOutputs{WorkspaceIdentity: identity}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.peer.ConfirmNativeWorkspaceCleanup(f.ctx, approved.ID, f.peerTasks); err != nil {
		t.Fatal(err)
	}
	settled, err := f.peer.ReleaseNativeWorkspaceReservation(f.ctx, approved.ID)
	if err != nil || settled.Status != "succeeded" || settled.AdmissionState != FixedAdmissionReleased || settled.WorkspaceCleanedAt.IsZero() ||
		len(settled.Artifacts) != 2 || settled.Nodes[approvalID].Approval == nil {
		t.Fatalf("approved run receipt lost after exact cleanup: %+v, %v", settled, err)
	}
	f.ticket(t, settled, FixedAdmissionReleased)
}

func TestScyllaExecutionFixedNativeApprovalReadsV14ScriptWithoutEvidence(t *testing.T) {
	f := testFixedNativeScript(t, "native-approval-v14-compatibility", nil)
	// Exercise the v14 script writes, with the new nullable column disabled
	// on the writer. The independent v15 reader uses its real projection.
	f.first.runs.nativeApprovals = false
	run, _, _ := finishApprovalScript(t, f)
	found, err := f.peer.runs.readCommand(f.ctx, strings.TrimPrefix(run.ID, runIDPrefix))
	if err != nil || found.nativeApproval != nil || found.nativeScript == nil || found.nativeScript.Result == nil ||
		found.run.Status != "succeeded" || len(found.run.Artifacts) != 1 {
		t.Fatalf("v15 could not read a v14 script-only run: %v", err)
	}
}

func TestScyllaExecutionFixedNativeApprovalPreflightRejectsOversizedScript(t *testing.T) {
	run, dispatch := coordinatorRun("approval-preflight", 1)
	id, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil {
		t.Fatal(err)
	}
	run.ID, run.ExecutionContext.RunID = id, id
	script := &run.WorkflowSnapshot.Nodes[0]
	script.Type, script.Script = "script", "printf test"
	run.WorkflowSnapshot.Nodes = append(run.WorkflowSnapshot.Nodes, domain.WorkflowNode{ID: "review", Type: "approval"})
	run.WorkflowSnapshot.Edges = []domain.WorkflowEdge{{ID: "then", Source: run.WorkflowSnapshot.Nodes[0].ID, Target: "review", When: "success"}}
	run.Nodes["review"] = &domain.NodeRun{NodeID: "review", Status: "pending"}
	if err := ValidateFixedNativeWorkflow(run); err != nil {
		t.Fatalf("valid Shell and terminal approval preflight: %v", err)
	}
	run.WorkflowSnapshot.Nodes[0].Script = strings.Repeat("x", 129<<10)
	if err := ValidateFixedNativeWorkflow(run); !errors.Is(err, ErrRunnerTaskUnsupported) {
		t.Fatalf("oversized shell passed queue preflight: %v", err)
	}
}
