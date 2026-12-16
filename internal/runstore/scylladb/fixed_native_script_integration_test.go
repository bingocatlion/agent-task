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

type fixedNativeScriptFixture struct {
	coordinatorFixture
	firstTasks, peerTasks *RunnerTasksRepo
	firstBlobs, peerBlobs *ArtifactsRepo
	fence                 FixedWorkerLeaseFence
	task                  domain.RunnerTask
}

func testFixedNativeScript(t *testing.T, key string, existing *domain.Artifact) fixedNativeScriptFixture {
	t.Helper()
	return testFixedNativeWorkflow(t, key, existing, "")
}

func testFixedNativeWorkflow(t *testing.T, key string, existing *domain.Artifact, approvalID string) fixedNativeScriptFixture {
	t.Helper()
	return testFixedNativeWorkflowWithRework(t, key, existing, approvalID, false)
}

func testFixedNativeWorkflowWithRework(t *testing.T, key string, existing *domain.Artifact, approvalID string, rework bool) fixedNativeScriptFixture {
	t.Helper()
	return testNativeWorkflowFixture(t, key, existing, approvalID, rework, nil)
}

func testNativeWorkflowFixture(t *testing.T, key string, existing *domain.Artifact, approvalID string, rework bool, configure func(coordinatorFixture, *domain.Run)) fixedNativeScriptFixture {
	t.Helper()
	f, claims, _ := testFixedWorkerCoordinator(t)
	proposed, dispatch := coordinatorRun(key, f.actor)
	proposed.ExecutionContext.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
	node := proposed.WorkflowSnapshot.Nodes[0]
	node.Type = "script"
	node.Script = "printf fixture-output > report.txt"
	node.ArtifactOutputs = []domain.ArtifactContract{{Path: "report.txt", Name: "report", Required: true, MediaType: "text/plain"}}
	proposed.WorkflowSnapshot.Nodes = []domain.WorkflowNode{node}
	proposed.WorkflowSnapshot.Edges = nil
	if approvalID != "" {
		proposed.WorkflowSnapshot.Nodes = append(proposed.WorkflowSnapshot.Nodes, domain.WorkflowNode{ID: approvalID, Type: "approval", Name: "Terminal review"})
		if rework {
			proposed.WorkflowSnapshot.Nodes[1].RejectTo = node.ID
		}
		proposed.WorkflowSnapshot.Edges = []domain.WorkflowEdge{{ID: "review-report", Source: node.ID, Target: approvalID, When: "success"}}
		proposed.Nodes[approvalID] = &domain.NodeRun{NodeID: approvalID, Status: "pending"}
	}
	if existing != nil {
		runID, err := f.first.runs.AllocateDispatchRunID(dispatch)
		if err != nil {
			t.Fatal(err)
		}
		existing.RunID = runID
		proposed.Artifacts = []domain.Artifact{*existing}
		proposed.ArtifactCount = 3
	}
	if configure != nil {
		configure(f, &proposed)
	}
	run, created, err := f.first.Submit(f.ctx, proposed, dispatch)
	if err != nil || !created {
		t.Fatalf("native run submission: %t, %v", created, err)
	}
	held := workerHeldTicket(t, f, run)
	guard := testWorkerClaimGuard(t, run.ID, 1)
	grant, err := claims.Claim(f.ctx, held, "script-worker-a", guard, 25*time.Second, time.Minute)
	if err != nil || grant.Generation != 1 || !grant.Live {
		t.Fatalf("native worker first grant: %+v, %v", grant, err)
	}
	task, err := BuildFixedNativeScriptTask(run)
	if err != nil {
		t.Fatal(err)
	}
	open := func(c *FixedAdmissionCoordinator) (*RunnerTasksRepo, *ArtifactsRepo) {
		keyspace := strings.Trim(strings.TrimSuffix(c.runs.table, "."+runCommandTable), `"`)
		tasks, err := OpenRunnerTasksRepo(f.ctx, c.runs.session, keyspace, c.runners)
		if err != nil {
			t.Fatal(err)
		}
		blobs, err := OpenArtifactsRepo(f.ctx, c.runs.session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		return tasks, blobs
	}
	firstTasks, firstBlobs := open(f.first)
	peerTasks, peerBlobs := open(f.peer)
	return fixedNativeScriptFixture{coordinatorFixture: f, firstTasks: firstTasks, peerTasks: peerTasks,
		firstBlobs: firstBlobs, peerBlobs: peerBlobs, task: task,
		fence: FixedWorkerLeaseFence{FirstClaim: guard, WorkerID: grant.WorkerID, Generation: 1}}
}

func TestScyllaExecutionFixedNativeScriptRecoversAuthoritativeReceipt(t *testing.T) {
	existing := domain.Artifact{ID: "existing-run-report", Name: "prior metadata", Path: "prior.txt", MediaType: "text/plain",
		SHA256: artifactDigest(nil), CreatedAt: time.Unix(1, 0).UTC()}
	f := testFixedNativeScript(t, "native-intent-recovery", &existing)
	runs, peer := f.first.runs, f.peer.runs
	if err := f.firstTasks.PutRunnerTask(f.task); !errors.Is(err, ErrFixedNativeScriptConflict) {
		t.Fatalf("marked Run accepted task before native intent: %v", err)
	}
	changed := f.task
	changed.Command = "printf unexpected"
	if _, err := runs.PrepareFixedNativeScript(f.ctx, f.fence, changed); !errors.Is(err, ErrFixedNativeScriptConflict) {
		t.Fatalf("worker changed the frozen workflow script: %v", err)
	}
	prepared, err := runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task)
	if err != nil || prepared.Task.ID != f.task.ID || prepared.NodeAttempt != 1 || prepared.Completed {
		t.Fatalf("native script preparation: %+v, %v", prepared, err)
	}
	if err := f.firstTasks.PutRunnerTask(changed); !errors.Is(err, ErrFixedNativeScriptConflict) {
		t.Fatalf("Runner queue accepted modified intent bytes: %v", err)
	}
	if err := f.firstTasks.PutRunnerTask(prepared.Task); err != nil {
		t.Fatal(err)
	}
	if err := f.peerTasks.PutRunnerTask(prepared.Task); err != nil {
		t.Fatalf("exact persisted task could not replay: %v", err)
	}
	if _, err := runs.CompleteFixedNativeScript(f.ctx, f.fence, f.firstTasks, f.firstBlobs); !errors.Is(err, ErrFixedNativeScriptPending) {
		t.Fatalf("pending Runner task completed the run: %v", err)
	}
	claimed, ok, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !ok || claimed.Attempt != 1 || claimed.ID != prepared.Task.ID {
		t.Fatalf("native task claim: %+v, %t, %v", claimed, ok, err)
	}
	if err := f.peerTasks.StartRunnerTask(claimed.ID, coordinatorRunner, claimed.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	if observed, ok, err := runs.ReadFixedNativeScript(f.ctx, f.task.RunID); err != nil || !ok || observed.RunnerAttempt != claimed.Attempt {
		t.Fatalf("Runner Start lacked a persisted exact attempt: %+v, %t, %v", observed, ok, err)
	}
	if count, err := f.peerTasks.AppendLeasedRunnerTaskEvents(claimed.ID, coordinatorRunner, claimed.Attempt, time.Now(),
		[]domain.RunnerTaskEvent{{Seq: 4, Type: "stdout", Data: "fixture-output", Ts: time.Now()}}); err != nil || count != 1 {
		t.Fatalf("persist Runner stdout: %d, %v", count, err)
	}
	const outputPath, body = "report.txt", "fixture-output"
	blob, err := f.peerBlobs.SaveArtifactBlob(f.ctx, claimed.RunID, domain.RunnerOutputBlobID(claimed.ID, outputPath, claimed.Attempt), strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	exit := 0
	outputs := &domain.RunnerTaskOutputs{FileBlobs: map[string]domain.ArtifactBlob{outputPath: blob}}
	if err := f.peerTasks.CompleteRunnerTask(claimed.ID, coordinatorRunner, claimed.Attempt, domain.RunnerTaskSuccess,
		&exit, body, "", nil, outputs, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := runs.SurrenderFixedWorkerLease(f.ctx, f.fence, newFixedRunTestOp(t)); err != nil {
		t.Fatal(err)
	}
	lease, err := peer.TakeoverFixedWorkerLease(f.ctx, f.fence.FirstClaim, f.fence.Generation, "script-worker-b", time.Minute, newFixedRunTestOp(t))
	if err != nil || lease.Fence.Generation != 2 || !lease.Live {
		t.Fatalf("replacement Worker lease: %+v, %v", lease, err)
	}
	if _, err := runs.CompleteFixedNativeScript(f.ctx, f.fence, f.firstTasks, f.firstBlobs); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old Worker projected the immutable receipt: %v", err)
	}
	completed, err := peer.CompleteFixedNativeScript(f.ctx, lease.Fence, f.peerTasks, f.peerBlobs)
	if err != nil || completed.Status != "succeeded" || completed.Generation != 2 || completed.OwnerInstanceID != "" ||
		completed.Nodes[claimed.NodeID].Output != body || completed.Nodes[claimed.NodeID].Attempt != 1 ||
		len(completed.Artifacts) != 2 || completed.Artifacts[0] != existing || completed.ArtifactCount != 4 {
		t.Fatalf("replacement Worker did not commit the authoritative receipt: %+v, %v", completed, err)
	}
	proof, found, err := runs.ReadFixedNativeScript(f.ctx, f.task.RunID)
	if err != nil || !found || !proof.Completed || proof.Task.ID != claimed.ID || proof.EventCursor != 4 || proof.RunnerAttempt != 1 {
		t.Fatalf("run did not retain native script completion evidence: %+v, %t, %v", proof, found, err)
	}
	artifact, reader, err := f.firstBlobs.OpenArtifactContent(f.ctx, completed.ID, completed.Artifacts[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(reader)
	if err := errors.Join(readErr, reader.Close()); err != nil || string(data) != body || artifact.SHA256 != blob.SHA256 {
		t.Fatalf("published Run artifact does not match Runner bytes: %v", err)
	}
	if replay, err := peer.CompleteFixedNativeScript(f.ctx, lease.Fence, f.peerTasks, f.peerBlobs); err != nil ||
		replay.Revision != completed.Revision || len(replay.Events) != len(completed.Events) || replay.ArtifactCount != 4 ||
		len(replay.Artifacts) != 2 || replay.Artifacts[0] != existing {
		t.Fatalf("exact Worker re-projected the terminal receipt: %v", err)
	}
	f.ticket(t, completed, FixedAdmissionHeld)
}

func TestScyllaExecutionFixedNativeScriptDeniesStartAfterTaskCancellation(t *testing.T) {
	f := testFixedNativeScript(t, "native-cancel-before-start", nil)
	prepared, err := f.first.runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.firstTasks.PutRunnerTask(prepared.Task); err != nil {
		t.Fatal(err)
	}
	claimed, found, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !found || claimed.ID != f.task.ID {
		t.Fatalf("claim before cancellation: %t, %v", found, err)
	}
	if err := f.firstTasks.CancelRunnerTask(claimed.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := f.peerTasks.StartRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, time.Now()); err == nil {
		t.Fatal("cancelled Runner task passed Start authorization")
	}
	proof, found, err := f.first.runs.ReadFixedNativeScript(f.ctx, f.task.RunID)
	if err != nil || !found || proof.RunnerAttempt != 0 || proof.Completed {
		t.Fatalf("rejected Start created a process permit: %+v, %t, %v", proof, found, err)
	}
	if err := f.peerTasks.CompleteRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, domain.RunnerTaskCanceled,
		nil, "", "", nil, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	completed, err := f.first.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.firstTasks, f.firstBlobs)
	if err != nil || completed.Status != "cancelled" || completed.OwnerInstanceID != "" || len(completed.Artifacts) != 0 {
		t.Fatalf("cancelled task did not project its actual receipt: %+v, %v", completed, err)
	}
	f.ticket(t, completed, FixedAdmissionHeld)
}
