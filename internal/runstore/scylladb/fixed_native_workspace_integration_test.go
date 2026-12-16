// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

func expireNativeCheckpointLeaseForTest(t *testing.T, f fixedNativeScriptFixture, runID string) {
	t.Helper()
	r := f.first.runs
	command, err := r.readNativeCheckpointCommand(f.ctx, runID)
	if err != nil || command.nativeCheckpoint == nil {
		t.Fatalf("read checkpoint lease for simulated crash: %v", err)
	}
	// Backdate the persisted lease so authorization and LWT use the real
	// database clock without waiting the full application lease window.
	next := *command.nativeCheckpoint
	next.ChangedMS = max(next.SavedMS, command.serverNow.Add(-time.Second).UnixMilli())
	next.DeadlineMS = next.ChangedMS + 1
	if next.DeadlineMS >= command.serverNow.UnixMilli() {
		t.Fatal("fixture archive must predate the expiring lease")
	}
	payload, err := encodeNativeWorkspaceCheckpoint(next)
	if err != nil {
		t.Fatal(err)
	}
	applied, err := r.cas(f.ctx, "UPDATE "+r.table+" SET native_checkpoint = ?, native_checkpoint_until_ms = ?, command_version = ? WHERE command_id = ? IF command_version = ?",
		payload, next.DeadlineMS, command.version+1, command.address, command.version)
	if err != nil || !applied {
		t.Fatalf("expire exact fixture lease: %t, %v", applied, err)
	}
}

func TestScyllaExecutionNativeWorkspaceCheckpointFencesApprovalAndRestore(t *testing.T) {
	const gateID = "terminal-review"
	f := testFixedNativeWorkflow(t, "native-checkpoint-fences", nil, gateID)
	waiting, _, identity := finishApprovalScript(t, f)
	runs, peer := f.first.runs, f.peer.runs
	state, found, err := peer.ReadNativeWorkspaceCheckpoint(f.ctx, waiting.ID)
	if err != nil || !found || state.Status != "idle" || !state.CanCapture || state.Restorable {
		t.Fatalf("initial checkpoint capability: %+v %t %v", state, found, err)
	}
	type result struct {
		lease NativeWorkspaceCheckpointLease
		err   error
	}
	claims := make(chan result, 2)
	try := func(r *RunsRepo, tasks *RunnerTasksRepo) {
		lease, err := r.BeginNativeWorkspaceCheckpoint(f.ctx, waiting.ID, NativeWorkspaceCapture, tasks)
		claims <- result{lease, err}
	}
	go try(runs, f.firstTasks)
	go try(peer, f.peerTasks)
	var old NativeWorkspaceCheckpointLease
	busy := 0
	for range 2 {
		response := <-claims
		switch {
		case response.err == nil:
			old = response.lease
		case errors.Is(response.err, ErrNativeWorkspaceCheckpointInUse):
			busy++
		default:
			t.Fatalf("capture lease race: %v", response.err)
		}
	}
	if busy != 1 || old.ID == (gocql.UUID{}) || old.WorkspaceIdentity != identity || old.RunnerID != coordinatorRunner {
		t.Fatal("capture did not acquire one exact original Runner lease")
	}
	for _, operation := range []string{NativeWorkspaceCapture, ""} {
		resolved, projectID, err := peer.ResolveNativeWorkspaceCheckpointLease(f.ctx, waiting.ID, old.ID, old.Generation, operation)
		if err != nil || resolved != old || projectID != coordinatorProject || !domain.ValidRunnerWorkspaceIdentity(resolved.TransferScope(waiting.ID)) {
			t.Fatalf("peer lease resolver did not return the exact current capability: %v", err)
		}
	}
	if _, _, err := peer.ResolveNativeWorkspaceCheckpointLease(f.ctx, waiting.ID, old.ID, old.Generation, NativeWorkspaceRestore); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
		t.Fatalf("capture lease authorized restore operation: %v", err)
	}
	actor := FixedNativeApprovalActor{UserID: f.actor, Login: "fixed-admission-actor"}
	decision := domain.HumanDecision{NodeID: gateID, Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
	if _, err := runs.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, actor, f.firstBlobs); !errors.Is(err, ErrNativeWorkspaceCheckpointInUse) {
		t.Fatalf("approval bypassed a live capture lease: %v", err)
	}
	if renewed, err := peer.RenewNativeWorkspaceCheckpoint(f.ctx, waiting.ID, old); err != nil || renewed.ID != old.ID ||
		renewed.Generation != old.Generation || renewed.Until.Before(old.Until) || renewed.TransferScope(waiting.ID) != old.TransferScope(waiting.ID) {
		t.Fatalf("renew exact current capture: %v", err)
	}
	expireNativeCheckpointLeaseForTest(t, f, waiting.ID)
	if err := peer.AuthorizeNativeWorkspaceCheckpoint(f.ctx, waiting.ID, old); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
		t.Fatalf("expired capture remained authorized: %v", err)
	}
	lease, err := peer.BeginNativeWorkspaceCheckpoint(f.ctx, waiting.ID, NativeWorkspaceCapture, f.peerTasks)
	if err != nil || lease.Generation != old.Generation+1 || lease.ID == old.ID {
		t.Fatalf("new capture did not fence the expired attempt: %v", err)
	}
	if _, _, err := runs.ResolveNativeWorkspaceCheckpointLease(f.ctx, waiting.ID, old.ID, old.Generation, ""); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
		t.Fatalf("peer close resolved stale generation: %v", err)
	}
	if lease.TransferScope(waiting.ID) == old.TransferScope(waiting.ID) {
		t.Fatal("checkpoint takeover reused the prior Runner transfer scope")
	}
	const body = "workspace checkpoint fixture archive"
	archive := NativeWorkspaceCheckpointArchive{ID: lease.ID, Size: int64(len(body)), SHA256: artifactDigest([]byte(body))}
	if _, err := peer.FinishNativeWorkspaceCheckpoint(f.ctx, waiting.ID, lease, &archive, nil); !errors.Is(err, ErrCheckpointArchiveMissing) {
		t.Fatalf("capture exposed an unstaged archive: %v", err)
	}
	keyspace := strings.Trim(strings.TrimSuffix(peer.table, "."+runCommandTable), `"`)
	bodies, err := OpenCheckpointArchivesRepo(f.ctx, peer.session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if err := bodies.StageCheckpointArchive(f.ctx, waiting.ID, archive, strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := runs.FinishNativeWorkspaceCheckpoint(f.ctx, waiting.ID, old, nil, errors.New("obsolete")); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
		t.Fatalf("expired attempt replaced the new capture: %v", err)
	}
	saved, err := peer.FinishNativeWorkspaceCheckpoint(f.ctx, waiting.ID, lease, &archive, nil)
	if err != nil || saved.Status != "saved" || saved.CanCapture || saved.Restorable || saved.SavedAt == nil {
		t.Fatalf("captured archive state before approval: %+v, %v", saved, err)
	}
	if _, err := runs.BeginNativeWorkspaceCheckpoint(f.ctx, waiting.ID, NativeWorkspaceCapture, f.firstTasks); !errors.Is(err, ErrNativeWorkspaceCheckpointConflict) {
		t.Fatalf("capture could replace its published immutable archive: %v", err)
	}
	encoded, err := json.Marshal(saved)
	if err != nil || strings.Contains(string(encoded), archive.ID.String()) || strings.Contains(string(encoded), identity) || strings.Contains(string(encoded), coordinatorRunner) || strings.Contains(string(encoded), coordinatorProject) || saved.ProjectID != coordinatorProject {
		t.Fatal("public checkpoint state exposed storage or Runner authority data")
	}
	if approved, err := peer.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, actor, f.peerBlobs); err != nil || approved.Status != "succeeded" {
		t.Fatalf("approval after captured archive: %v", err)
	}
	if _, err := peer.BeginNativeWorkspaceCheckpoint(f.ctx, waiting.ID, NativeWorkspaceRestore, nil); !errors.Is(err, ErrNativeWorkspaceCheckpointConflict) {
		t.Fatalf("restore started before original cleanup receipt: %v", err)
	}
	cleanupCheckpointFixture(t, f, waiting.ID, identity)
	checkNativeCheckpointRestoreFence(t, f, waiting.ID, archive)
}

func TestScyllaExecutionNativeWorkspaceCheckpointApprovalRetiresExpiredCapture(t *testing.T) {
	const gateID = "terminal-review"
	f := testFixedNativeWorkflow(t, "native-checkpoint-expired-approval", nil, gateID)
	waiting, _, _ := finishApprovalScript(t, f)
	lease, err := f.first.runs.BeginNativeWorkspaceCheckpoint(f.ctx, waiting.ID, NativeWorkspaceCapture, f.firstTasks)
	if err != nil {
		t.Fatal(err)
	}
	expireNativeCheckpointLeaseForTest(t, f, waiting.ID)
	actor := FixedNativeApprovalActor{UserID: f.actor, Login: "fixed-admission-actor"}
	decision := domain.HumanDecision{NodeID: gateID, Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
	approved, err := f.peer.runs.ApproveFixedNativeRun(f.ctx, waiting.ID, coordinatorProject, decision, actor, f.peerBlobs)
	if err != nil || approved.Status != "succeeded" {
		t.Fatalf("approval could not retire expired capture: %v", err)
	}
	if _, err := f.first.runs.FinishNativeWorkspaceCheckpoint(f.ctx, waiting.ID, lease, nil, errors.New("expired")); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
		t.Fatalf("expired capture could submit an outcome after approval: %v", err)
	}
	state, found, err := f.first.runs.ReadNativeWorkspaceCheckpoint(f.ctx, waiting.ID)
	if err != nil || !found || state.Status != "failed" || state.Archive != nil || state.CanCapture || state.Restorable {
		t.Fatalf("unexpected expired-capture state: %+v, %t, %v", state, found, err)
	}
}

func checkNativeCheckpointRestoreFence(t *testing.T, f fixedNativeScriptFixture, runID string, archive NativeWorkspaceCheckpointArchive) {
	t.Helper()
	runs, peer := f.first.runs, f.peer.runs
	cleaned, found := peer.RunState(runID)
	if !found || cleaned.WorkspaceCleanedAt.IsZero() || cleaned.AdmissionState != FixedAdmissionReleased {
		t.Fatal("restore fixture lacks original cleanup and release")
	}
	restore, err := runs.BeginNativeWorkspaceCheckpoint(f.ctx, runID, NativeWorkspaceRestore, nil)
	if err != nil || restore.Archive == nil || *restore.Archive != archive {
		t.Fatalf("restore did not select original published bytes: %v", err)
	}
	resolved, project, err := peer.ResolveNativeWorkspaceCheckpointLease(f.ctx, runID, restore.ID, restore.Generation, NativeWorkspaceRestore)
	if err != nil || project != coordinatorProject || resolved.ID != restore.ID || resolved.WorkspaceIdentity != restore.WorkspaceIdentity ||
		resolved.Archive == nil || *resolved.Archive != archive {
		t.Fatalf("restore relay did not derive the immutable archive and Runner binding: %v", err)
	}
	if err := peer.DeleteRun(runID); !errors.Is(err, ErrNativeWorkspaceCheckpointInUse) {
		t.Fatalf("deletion ignored the live restore lease: %v", err)
	}
	expireNativeCheckpointLeaseForTest(t, f, runID)
	takeover, err := peer.BeginNativeWorkspaceCheckpoint(f.ctx, runID, NativeWorkspaceRestore, nil)
	if err != nil || takeover.Generation != restore.Generation+1 || takeover.Archive == nil || *takeover.Archive != archive {
		t.Fatalf("restore takeover selected different data: %v", err)
	}
	if _, err := runs.FinishNativeWorkspaceCheckpoint(f.ctx, runID, restore, &archive, nil); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
		t.Fatalf("obsolete restore wrote ready state: %v", err)
	}
	final, err := peer.FinishNativeWorkspaceCheckpoint(f.ctx, runID, takeover, &archive, nil)
	if err != nil || final.Status != "ready" || final.RestoredAt == nil || final.Restorable {
		t.Fatalf("current exact restore did not commit: %+v, %v", final, err)
	}
	if replay, err := runs.FinishNativeWorkspaceCheckpoint(f.ctx, runID, takeover, &archive, nil); err != nil ||
		replay.Status != final.Status || replay.RestoredAt == nil || !replay.RestoredAt.Equal(*final.RestoredAt) {
		t.Fatalf("acknowledged restore could not reconcile its exact receipt: %v", err)
	}
	settled, found := peer.RunState(runID)
	if !found || settled.Status != "succeeded" || !settled.WorkspaceCleanedAt.Equal(cleaned.WorkspaceCleanedAt) ||
		settled.AdmissionState != FixedAdmissionReleased || settled.Revision != cleaned.Revision {
		t.Fatal("workspace restore changed the original run, cleanup, or admission facts")
	}
}

func cleanupCheckpointFixture(t *testing.T, f fixedNativeScriptFixture, runID, identity string) {
	t.Helper()
	task, err := f.first.PrepareNativeWorkspaceCleanup(f.ctx, runID, f.firstTasks)
	if err != nil || task.ExpectedWorkspaceIdentity != identity {
		t.Fatalf("prepare exact workspace cleanup: %v", err)
	}
	claim, found, err := f.peerTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !found || claim.ID != task.ID || claim.ExpectedWorkspaceIdentity != identity || claim.WorkspaceCleanupGeneration != task.WorkspaceCleanupGeneration {
		t.Fatalf("claim original cleanup task: %t, %v", found, err)
	}
	if err := f.peerTasks.StartRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, time.Now()); err != nil {
		t.Fatalf("start original cleanup task: %v", err)
	}
	exit := 0
	outputs := &domain.RunnerTaskOutputs{WorkspaceIdentity: identity}
	complete := func() error {
		return f.peerTasks.CompleteRunnerTask(claim.ID, claim.RunnerID, claim.Attempt, domain.RunnerTaskSuccess, &exit, "", "", nil, outputs, time.Now())
	}
	if claim.WorkspaceCleanupGeneration != 0 {
		if claim.WorkspaceCleanupGeneration != f.fence.Generation {
			t.Fatalf("cleanup generation %d, want final Worker generation %d", claim.WorkspaceCleanupGeneration, f.fence.Generation)
		}
		// A recoverable cleanup needs the Runner's durable witness. The legacy
		// identity-only receipt must fail without consuming this lease.
		if err := complete(); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
			t.Fatalf("cleanup without witness: %v", err)
		}
		if _, err := f.peer.ReleaseNativeWorkspaceReservation(f.ctx, runID); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
			t.Fatalf("release without cleanup witness: %v", err)
		}
		outputs.WorkspaceCleanupWitness = strings.Repeat("e", 64)
	}
	if err := complete(); err != nil {
		t.Fatalf("complete original cleanup task: %v", err)
	}
	if _, err := f.peer.ConfirmNativeWorkspaceCleanup(f.ctx, runID, f.peerTasks); err != nil {
		t.Fatalf("confirm original cleanup: %v", err)
	}
	settled, err := f.peer.ReleaseNativeWorkspaceReservation(f.ctx, runID)
	if err != nil || settled.ID != runID || settled.Status != "succeeded" || settled.AdmissionState != FixedAdmissionReleased || settled.WorkspaceCleanedAt.IsZero() {
		t.Fatalf("release after confirmed cleanup: %v", err)
	}
	f.ticket(t, settled, FixedAdmissionReleased)
}
