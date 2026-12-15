// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
)

func TestScyllaExecutionNativeCleanupPreservesV11UnboundIntent(t *testing.T) {
	f := testFixedNativeScript(t, "native-v11-preserved", nil)
	runs := f.first.runs
	f.task.Invocation.RequireWorkspaceIdentity = false
	// Write the original v11 intent through its existing write path. The
	// independent reader still uses the current release checks.
	runs.nativeCleanup = false
	prepared, err := runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task)
	runs.nativeCleanup = true
	if err != nil {
		t.Fatal(err)
	}
	decoded, found, err := f.peer.runs.ReadFixedNativeScript(f.ctx, f.task.RunID)
	if err != nil || !found || decoded.Task.Invocation == nil || decoded.Task.Invocation.RequireWorkspaceIdentity ||
		decoded.Task.ID != prepared.Task.ID {
		t.Fatalf("v12 could not read its predecessor's exact task: %+v %t %v", decoded, found, err)
	}
	if err := f.peerTasks.PutRunnerTask(decoded.Task); err != nil {
		t.Fatal(err)
	}
	claim, found, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !found || claim.ID != f.task.ID {
		t.Fatalf("v11 task could not resume: %+v %t %v", claim, found, err)
	}
	if err := f.peerTasks.StartRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	exitCode := 0
	if err := f.peerTasks.CompleteRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, domain.RunnerTaskSuccess,
		&exitCode, "v11 stored terminal result", "", nil,
		&domain.RunnerTaskOutputs{WorkspaceIdentity: strings.Repeat("b", 64)}, time.Now()); err != nil {
		t.Fatal(err)
	}
	run, err := f.peer.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.peerTasks, f.peerBlobs)
	if err != nil || run.Nodes[claim.NodeID] == nil || run.Nodes[claim.NodeID].Output != "v11 stored terminal result" {
		t.Fatalf("v11 result could not project: %+v %v", run, err)
	}
	if _, err := f.peer.PrepareNativeWorkspaceCleanup(f.ctx, run.ID, f.peerTasks); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("a result on an unbound legacy task was accepted as workspace proof: %v", err)
	}
	f.ticket(t, run, FixedAdmissionHeld)
}

func TestScyllaExecutionNativeCleanupRejectsPreCapabilityRunner(t *testing.T) {
	f := testFixedNativeScript(t, "native-runner-capability", nil)
	prepared, err := f.first.runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.firstTasks.PutRunnerTask(prepared.Task); err != nil {
		t.Fatal(err)
	}
	heartbeat := func(version string) {
		t.Helper()
		now := time.Now().UTC()
		if err := f.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, f.hash,
			[]domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}, version, true, now, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	heartbeat(domain.RunnerVersionVerifiedGitCheckout)
	providers := []string{"terminal"}
	if available, err := f.peerTasks.RunnerTaskAvailable(coordinatorRunner, providers, true); available || err != nil {
		t.Fatalf("older Runner saw a task requiring workspace identity: %t %v", available, err)
	}
	if _, found, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, providers, time.Now(), time.Minute, true); found || err != nil {
		t.Fatalf("older Runner received a task requiring workspace identity: %t %v", found, err)
	}
	heartbeat(domain.RunnerVersionBoundWorkspaceIdentity)
	claim, found, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, providers, time.Now(), time.Minute, true)
	if err != nil || !found || claim.Attempt != 1 || claim.ID != prepared.Task.ID {
		t.Fatalf("capable Runner did not receive the original first attempt: %+v %t %v", claim, found, err)
	}
	heartbeat(domain.RunnerVersionVerifiedGitCheckout)
	if err := f.peerTasks.StartRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, time.Now()); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("Runner downgrade escaped Start authority: %v", err)
	}
	current, found, err := f.peer.runs.ReadFixedNativeScript(f.ctx, claim.RunID)
	if err != nil || !found || current.RunnerAttempt != 0 {
		t.Fatalf("denied Start wrote the process permit: %+v %t %v", current, found, err)
	}
}

func TestScyllaExecutionNativeCleanupRecoversExactAttemptBeforeReleasing(t *testing.T) {
	f := testFixedNativeScript(t, "native-recoverable-cleanup", nil)
	run, _, identity := finishApprovalScript(t, f)
	if run.Status != "succeeded" {
		t.Fatalf("fixture requires a settled original script: %s", run.Status)
	}
	f.ticket(t, run, FixedAdmissionHeld)
	heartbeat := func(version string) {
		t.Helper()
		now := time.Now().UTC()
		if err := f.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, f.hash,
			[]domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}, version, true, now, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	heartbeat(domain.RunnerVersionRecoverableWorkspaceCleanup)
	intent, err := f.first.PrepareNativeWorkspaceCleanup(f.ctx, run.ID, f.firstTasks)
	if err != nil || intent.MaxAttempts != 2 || intent.WorkspaceCleanupGeneration != f.fence.Generation ||
		intent.ExpectedWorkspaceIdentity != identity {
		t.Fatalf("cleanup did not bind the original generation and identity: %+v %v", intent, err)
	}
	providers := []string{"terminal"}
	first, ok, err := f.firstTasks.ClaimRunnerTask(coordinatorRunner, providers, time.Now(), 2500*time.Millisecond, true)
	if err != nil || !ok || first.ID != intent.ID || first.Attempt != 1 {
		t.Fatalf("claim first cleanup: %t %v", ok, err)
	}
	if err := f.firstTasks.StartRunnerTask(first.ID, first.RunnerID, first.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	awaitScyllaTaskExpiry(t, f.ctx, f.peerTasks, first.ID)
	if _, err := f.peerTasks.ExpireRunnerTasks(time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.peer.ConfirmNativeWorkspaceCleanup(f.ctx, run.ID, f.peerTasks); !errors.Is(err, ErrFixedNativeCleanupPending) {
		t.Fatalf("expired cleanup attempt was treated as a receipt: %v", err)
	}
	f.ticket(t, run, FixedAdmissionHeld)
	heartbeat(domain.RunnerVersionBoundWorkspaceIdentity)
	if _, found, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, providers, time.Now(), time.Minute, true); err != nil || found {
		t.Fatalf("pre-witness Runner could claim the recoverable attempt: %t %v", found, err)
	}
	heartbeat(domain.RunnerVersionRecoverableWorkspaceCleanup)
	second, ok, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, providers, time.Now(), time.Minute, true)
	if err != nil || !ok || second.ID != intent.ID || second.Attempt != 2 ||
		second.WorkspaceCleanupGeneration != first.WorkspaceCleanupGeneration || second.ExpectedWorkspaceIdentity != first.ExpectedWorkspaceIdentity {
		t.Fatalf("retry changed immutable cleanup authority: %+v %v", second, err)
	}
	if err := f.peerTasks.StartRunnerTask(second.ID, second.RunnerID, second.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	exit := 0
	const result = "durable cleanup fixture"
	unproven := &domain.RunnerTaskOutputs{WorkspaceIdentity: identity}
	witness := &domain.RunnerTaskOutputs{WorkspaceIdentity: identity, WorkspaceCleanupWitness: strings.Repeat("e", 64)}
	if err := f.firstTasks.CompleteRunnerTask(first.ID, first.RunnerID, first.Attempt, domain.RunnerTaskSuccess,
		&exit, result, "", nil, witness, time.Now()); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("expired cleanup acknowledged active attempt's proof: %v", err)
	}
	if err := f.peerTasks.CompleteRunnerTask(second.ID, second.RunnerID, second.Attempt, domain.RunnerTaskSuccess,
		&exit, result, "", nil, unproven, time.Now()); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("absence of durable cleanup proof was accepted: %v", err)
	}
	if _, err := f.peer.ReleaseNativeWorkspaceReservation(f.ctx, run.ID); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("reservation released before original cleanup proof: %v", err)
	}
	if err := f.peerTasks.CompleteRunnerTask(second.ID, second.RunnerID, second.Attempt, domain.RunnerTaskSuccess,
		&exit, result, "", nil, witness, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.peer.ConfirmNativeWorkspaceCleanup(f.ctx, run.ID, f.peerTasks); err != nil {
		t.Fatal(err)
	}
	settled, err := f.peer.ReleaseNativeWorkspaceReservation(f.ctx, run.ID)
	if err != nil || settled.AdmissionState != FixedAdmissionReleased || settled.WorkspaceCleanedAt.IsZero() {
		t.Fatalf("valid recovered cleanup did not release: %+v %v", settled, err)
	}
	replay, err := f.first.ReleaseNativeWorkspaceReservation(f.ctx, run.ID)
	if err != nil || replay.Revision != settled.Revision || !replay.WorkspaceCleanedAt.Equal(settled.WorkspaceCleanedAt) {
		t.Fatalf("second release replaced original cleanup receipt: %+v %v", replay, err)
	}
	f.ticket(t, settled, FixedAdmissionReleased)
}
