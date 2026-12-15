// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
)

func cancellationHeartbeat(t *testing.T, f fixedNativeScriptFixture, version string) {
	t.Helper()
	now := time.Now().UTC()
	if err := f.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, f.hash, []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}, version, true, now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
}

func TestScyllaExecutionFixedNativeCancelRequiresCapableRunner(t *testing.T) {
	f := testFixedNativeScript(t, "cancel-capability", nil)
	id := f.task.RunID
	cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptCancellation)
	if ok, err := f.first.CanCancel(f.ctx, id); err != nil || !ok {
		t.Fatalf("active cancellation unavailable: %v", err)
	}
	cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptRework)
	if ok, err := f.first.CanCancel(f.ctx, id); err != nil || ok {
		t.Fatalf("downgrade still offers cancellation: %v", err)
	}
	if err := f.first.CancelForProject(f.ctx, id, coordinatorProject); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("old Runner accepted cancellation: %v", err)
	}
	current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, id)
	if err != nil || !found || current.Run.CancelRequested {
		t.Fatalf("old Runner mutated run: %v", err)
	}
	cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptCancellation)
	if err := f.first.CancelForProject(f.ctx, id, coordinatorProject); err != nil {
		t.Fatal(err)
	}
	cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptRework)
	if err := f.peer.CancelForProject(f.ctx, id, coordinatorProject); err != nil {
		t.Fatalf("pending replay after downgrade: %v", err)
	}
}

func TestScyllaExecutionFixedNativeCancelBeforePublish(t *testing.T) {
	for _, stage := range []string{"granted", "prepared", "queued"} {
		t.Run(stage, func(t *testing.T) {
			f := testFixedNativeScript(t, "native-cancel-"+stage, nil)
			id := f.task.RunID
			cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptCancellation)
			if stage != "granted" {
				if _, err := f.first.runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "queued" {
				if err := f.firstTasks.PutRunnerTask(f.task); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.peer.CancelForProject(f.ctx, id, coordinatorProject); err != nil {
				t.Fatal(err)
			}
			intent, err := f.first.runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task)
			if err != nil || !intent.CancelRequested {
				t.Fatalf("cancel flag unavailable to dispatch: %v", err)
			}
			run, err := f.first.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.firstTasks, f.firstBlobs)
			if err != nil || run.Status != "cancelled" {
				t.Fatalf("cancelled projection: %s %v", run.Status, err)
			}
			if err := f.firstTasks.PutRunnerTask(f.task); err != nil {
				t.Fatal(err)
			}
			row, err := f.peerTasks.readTask(f.ctx, f.task.ID, true)
			if err != nil || row.status != domain.RunnerTaskCanceled || row.attempt != 0 {
				t.Fatalf("late publish escaped cancellation: %s %v", row.status, err)
			}
			if released, err := f.peer.ReleaseNeverLeasedCancellation(f.ctx, id); err != nil || !released {
				t.Fatalf("release: %t %v", released, err)
			}
			f.ticket(t, run, FixedAdmissionReleased)
		})
	}
}

func TestScyllaExecutionFixedNativeCancelTakeover(t *testing.T) {
	for _, stage := range []string{"before-start", "running", "late-success", "expired", "missing-identity"} {
		t.Run(stage, func(t *testing.T) {
			f := testFixedNativeWorkflow(t, "native-cancel-"+stage, nil, "review")
			id := f.task.RunID
			cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptCancellation)
			if _, err := f.first.runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task); err != nil {
				t.Fatal(err)
			}
			if err := f.firstTasks.PutRunnerTask(f.task); err != nil {
				t.Fatal(err)
			}
			ttl := time.Minute
			if stage == "expired" {
				ttl = 2500 * time.Millisecond
			}
			claim, ok, err := f.firstTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), ttl, true)
			if err != nil || !ok || claim.ID != f.task.ID {
				t.Fatalf("claim: %t %v", ok, err)
			}
			if stage != "before-start" {
				if err := f.firstTasks.StartRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, time.Now()); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.peer.CancelForProject(f.ctx, id, "other"); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
				t.Fatalf("cross-project cancel: %v", err)
			}
			if ok, err := f.peer.CanCancel(f.ctx, id); err != nil || !ok {
				t.Fatalf("availability: %t %v", ok, err)
			}
			if err := f.peer.CancelForProject(f.ctx, id, coordinatorProject); err != nil {
				t.Fatal(err)
			}
			if err := f.first.CancelForProject(f.ctx, id, coordinatorProject); err != nil {
				t.Fatal(err)
			}
			if ok, err := f.peer.CanCancel(f.ctx, id); err != nil || ok {
				t.Fatalf("pending availability: %t %v", ok, err)
			}
			if stage == "before-start" {
				if err := f.firstTasks.StartRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, time.Now()); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
					t.Fatalf("start after run CAS: %v", err)
				}
			}
			if _, err := f.first.runs.SurrenderFixedWorkerLease(f.ctx, f.fence, newFixedRunTestOp(t)); err != nil {
				t.Fatal(err)
			}
			lease, err := f.peer.runs.TakeoverFixedWorkerLease(f.ctx, f.fence.FirstClaim, 1, "cancel-worker-b", time.Minute, newFixedRunTestOp(t))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.first.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.firstTasks, f.firstBlobs); !errors.Is(err, runstore.ErrRunLeaseLost) {
				t.Fatalf("stale Worker: %v", err)
			}
			complete := func() (domain.Run, error) {
				return f.peer.runs.CompleteFixedNativeScript(f.ctx, lease.Fence, f.peerTasks, f.peerBlobs)
			}
			if _, err := complete(); !errors.Is(err, ErrFixedNativeScriptPending) {
				t.Fatalf("before acknowledgement: %v", err)
			}
			desired, err := f.firstTasks.RenewRunnerTaskLease(claim.ID, claim.RunnerID, claim.Attempt, ttl, time.Now())
			if err != nil || desired != domain.RunnerTaskDesiredCancel {
				t.Fatalf("Runner signal: %s %v", desired, err)
			}
			if released, err := f.peer.ReleaseNeverLeasedCancellation(f.ctx, id); err != nil || released {
				t.Fatalf("early release: %t %v", released, err)
			}
			if stage == "expired" {
				awaitScyllaTaskExpiry(t, f.ctx, f.firstTasks, claim.ID)
				if _, err := f.firstTasks.ExpireRunnerTasks(time.Now()); err != nil {
					t.Fatal(err)
				}
				if _, err := complete(); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
					t.Fatalf("expiry acknowledged: %v", err)
				}
				current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, id)
				if err != nil || !found || !current.Run.CancelRequested || current.Run.Status != "running" {
					t.Fatalf("lost pending state: %v", err)
				}
				f.ticket(t, current.Run, FixedAdmissionHeld)
				return
			}
			status, exit := domain.RunnerTaskCanceled, 1
			if stage == "late-success" {
				status, exit = domain.RunnerTaskSuccess, 0
			}
			identity := strings.Repeat("a", 64)
			if stage == "missing-identity" {
				cancellationHeartbeat(t, f, domain.RunnerVersionBoundScriptRework)
				identity = ""
			}
			if err := f.firstTasks.CompleteRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, status, &exit, "", "", nil, &domain.RunnerTaskOutputs{WorkspaceIdentity: identity}, time.Now()); err != nil {
				t.Fatal(err)
			}
			run, err := complete()
			if err != nil || run.Status != "cancelled" || run.CancelRequested || run.Generation != 2 || run.Nodes[claim.NodeID].Status != "cancelled" {
				t.Fatalf("cancel winner: %s %v", run.Status, err)
			}
			f.ticket(t, run, FixedAdmissionHeld)
			cleanup, err := f.first.PrepareNativeWorkspaceCleanup(f.ctx, id, f.firstTasks)
			if stage == "missing-identity" {
				if !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
					t.Fatalf("unproved workspace authorized: %v", err)
				}
				if released, err := f.peer.ReleaseNeverLeasedCancellation(f.ctx, id); err != nil || released {
					t.Fatalf("missing identity released: %t %v", released, err)
				}
				f.ticket(t, run, FixedAdmissionHeld)
				return
			}
			if err != nil || cleanup.ExpectedWorkspaceIdentity != identity {
				t.Fatalf("cleanup proof: %v", err)
			}
			if _, err := f.peer.ReleaseNativeWorkspaceReservation(f.ctx, id); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
				t.Fatalf("release before cleanup: %v", err)
			}
		})
	}
}

func TestScyllaExecutionFixedNativeCancelPendingApproval(t *testing.T) {
	f := testFixedNativeWorkflow(t, "native-cancel-gate", nil, "review")
	waiting, _, identity := finishApprovalScript(t, f)
	if err := f.peer.CancelForProject(f.ctx, waiting.ID, coordinatorProject); err != nil {
		t.Fatal(err)
	}
	actor := FixedNativeApprovalActor{UserID: f.actor, Login: "fixed-admission-actor"}
	decision := domain.HumanDecision{NodeID: "review", Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
	if _, err := f.first.runs.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, actor, f.firstBlobs); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("late decision: %v", err)
	}
	current, found, err := f.first.runs.ReadFixedRunAdmission(f.ctx, waiting.ID)
	if err != nil || !found || current.Run.Status != "cancelled" || current.Run.Nodes["review"].Status != "cancelled" || current.Run.Nodes[f.task.NodeID].Status != "succeeded" || current.Run.ArtifactCount != 1 {
		t.Fatalf("gate result: %v", err)
	}
	cleanup, err := f.first.PrepareNativeWorkspaceCleanup(f.ctx, waiting.ID, f.firstTasks)
	if err != nil || cleanup.ExpectedWorkspaceIdentity != identity {
		t.Fatalf("gate cleanup: %v", err)
	}
}

func TestScyllaExecutionFixedNativeCancelRework(t *testing.T) {
	for _, stage := range []string{"unpublished", "late-success"} {
		t.Run(stage, func(t *testing.T) {
			f := testFixedNativeWorkflowWithRework(t, "native-cancel-rework-"+stage, nil, "review", true)
			waiting, _, identity := finishApprovalScript(t, f)
			now := time.Now().UTC()
			if err := f.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, f.hash, []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}, domain.RunnerVersionBoundScriptCancellation, true, now, now.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			actor := FixedNativeApprovalActor{UserID: f.actor, Login: "fixed-admission-actor"}
			req := domain.RejectRequest{NodeID: "review", Reason: "retry", Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
			if _, err := f.peer.runs.RejectFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, req, actor, f.peerTasks, f.peerBlobs); err != nil {
				t.Fatal(err)
			}
			lease, err := f.first.runs.TakeoverFixedWorkerLease(f.ctx, f.fence.FirstClaim, 1, "cancel-worker-rework", time.Minute, newFixedRunTestOp(t))
			if err != nil {
				t.Fatal(err)
			}
			script, ok, err := f.first.runs.ReadFixedNativeScript(f.ctx, waiting.ID)
			if err != nil || !ok || script.NodeAttempt != 2 {
				t.Fatalf("rework intent: %v", err)
			}
			task := script.Task
			if stage == "late-success" {
				if err := f.firstTasks.PutRunnerTask(task); err != nil {
					t.Fatal(err)
				}
				claim, ok, err := f.firstTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, now, time.Minute, true)
				if err != nil || !ok || claim.ID != task.ID {
					t.Fatalf("claim: %v", err)
				}
				if err := f.firstTasks.StartRunnerTask(task.ID, task.RunnerID, claim.Attempt, now); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.peer.CancelForProject(f.ctx, waiting.ID, coordinatorProject); err != nil {
				t.Fatal(err)
			}
			if stage == "late-success" {
				exit := 0
				if err := f.firstTasks.CompleteRunnerTask(task.ID, task.RunnerID, 1, domain.RunnerTaskSuccess, &exit, "", "", nil, &domain.RunnerTaskOutputs{WorkspaceIdentity: identity}, time.Now()); err != nil {
					t.Fatal(err)
				}
			}
			run, err := f.first.runs.CompleteFixedNativeScript(f.ctx, lease.Fence, f.firstTasks, f.firstBlobs)
			if err != nil || run.Status != "cancelled" || run.ArtifactCount != 2 {
				t.Fatalf("cancelled rework projection: %s %v", run.Status, err)
			}
			if released, err := f.peer.ReleaseNeverLeasedCancellation(f.ctx, waiting.ID); err != nil || released {
				t.Fatalf("lost prior workspace: %t %v", released, err)
			}
			cleanup, err := f.first.PrepareNativeWorkspaceCleanup(f.ctx, waiting.ID, f.firstTasks)
			if err != nil || cleanup.ExpectedWorkspaceIdentity != identity {
				t.Fatalf("rework cleanup: %v", err)
			}
		})
	}
}
