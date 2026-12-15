// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func projectAutoProposal(key string, actor int64, automatic bool) (domain.Run, runstore.Dispatch) {
	run, dispatch := coordinatorRun(key, actor)
	node := run.WorkflowSnapshot.Nodes[0]
	node.Type, node.Script = "script", "printf 'project-auto fixture'"
	run.WorkflowSnapshot.Nodes = []domain.WorkflowNode{node}
	run.WorkflowSnapshot.Edges = nil
	run.ExecutionContext.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
	if automatic {
		run.ExecutionContext.ExecutionPool = domain.ExecutionPoolProjectAuto
		run = clearProjectAutoRunner(run)
	}
	return run, dispatch
}

func projectAutoSubmit(t *testing.T, f coordinatorFixture, key string, automatic bool) (domain.Run, runstore.Dispatch) {
	t.Helper()
	proposed, dispatch := projectAutoProposal(key, f.actor, automatic)
	run, created, err := f.first.Submit(f.ctx, proposed, dispatch)
	if err != nil || !created || run.Status != "queued" || run.ID == "" {
		t.Fatalf("submit %q: id=%s status=%s created=%t err=%v", dispatch.DispatchKey, run.ID, run.Status, created, err)
	}
	return run, dispatch
}

func registerAutoFixtureRunner(t *testing.T, f coordinatorFixture, runnerID, hash, projectID string) {
	t.Helper()
	now := time.Now()
	expiry := now.Add(10 * time.Minute)
	runner := domain.Runner{ID: runnerID, OwnerUserID: f.owner, SessionTokenHash: hash, SessionExpiresAt: &expiry, LastSeenAt: &now,
		Status: domain.RunnerStatusOnline, OS: "darwin", NativeSandboxAvailable: true, RunnerVersion: domain.RunnerVersionBoundWorkspaceIdentity,
		Runtimes: []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}}
	if err := f.first.runners.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	if err := f.peer.runners.SetRunnerSharedProjects(runnerID, f.owner, []string{projectID}); err != nil {
		t.Fatal(err)
	}
	if err := f.first.runners.SetOwnedRunnerRunLimit(f.ctx, runnerID, f.owner, 1); err != nil {
		t.Fatal(err)
	}
}

func requireAutomaticOffer(t *testing.T, f coordinatorFixture, id, runnerID string, epoch int64) FixedAdmissionTicket {
	t.Helper()
	current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, id)
	if err != nil || !found || current.RunnerID != runnerID || current.State != FixedAdmissionHeld || current.Ticket.Epoch != epoch {
		t.Fatalf("expected epoch %d on %s: %+v found=%t err=%v", epoch, runnerID, current.Ticket, found, err)
	}
	return current.Ticket
}

func TestScyllaExecutionProjectAutoFIFOReplayAndConcurrentSelection(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	fixedRun, _ := projectAutoSubmit(t, f, "oldest-fixed", false)
	auto, dispatch := projectAutoSubmit(t, f, "queued-auto", true)
	if auto.ExecutionContext.ExecutionRunnerID != "" || auto.AdmissionState != FixedAdmissionQueued {
		t.Fatalf("submit picked a Runner before Worker scheduling: %+v", auto.ExecutionContext)
	}
	if replay, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch); err != nil || replay.ID != auto.ID || !replay.QueueEnteredAt.Equal(auto.QueueEnteredAt) {
		t.Fatalf("lost automatic dispatch response did not replay original run: %s %v", replay.ID, err)
	}
	changed := dispatch
	changed.Fingerprint += "x"
	if _, err := f.peer.ReplayFixedDispatch(f.ctx, changed); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("different payload replaced automatic dispatch: %v", err)
	}
	if _, err := f.first.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	f.ticket(t, fixedRun, FixedAdmissionHeld)
	if got, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, auto.ID); err != nil || !found || got.RunnerID != "" {
		t.Fatalf("automatic run passed older fixed work: %+v %v", got.Ticket, err)
	}
	const eligible, other, wrong = "a-project-auto-runner", "b-project-auto-runner", "0-outside-project-runner"
	if err := f.first.runners.projects.PutProject(domain.Project{ID: "other-auto-project", OwnerID: f.owner, Name: "Other"}); err != nil {
		t.Fatal(err)
	}
	registerAutoFixtureRunner(t, f, eligible, strings.Repeat("d", 64), coordinatorProject)
	registerAutoFixtureRunner(t, f, other, strings.Repeat("e", 64), coordinatorProject)
	registerAutoFixtureRunner(t, f, wrong, strings.Repeat("f", 64), "other-auto-project")
	start := make(chan struct{})
	results := make(chan error, 3)
	for _, input := range []struct {
		coordinator *FixedAdmissionCoordinator
		runnerID    string
	}{{f.first, eligible}, {f.peer, eligible}, {f.peer, other}} {
		go func() {
			<-start
			_, err := input.coordinator.PromoteNativeRunner(f.ctx, input.runnerID)
			results <- err
		}()
	}
	close(start)
	for range 3 {
		if err := <-results; err != nil && !errors.Is(err, ErrFixedRunAdmissionConflict) && !errors.Is(err, ErrFixedAdmissionConflict) {
			t.Fatal(err)
		}
	}
	requireAutomaticOffer(t, f, auto.ID, eligible, 1)
	for _, id := range []string{other, wrong, coordinatorRunner} {
		if _, found, err := f.peer.queue.ReadTicket(f.ctx, id, auto.ID); err != nil || found {
			t.Fatalf("automatic placement left a duplicate or foreign offer on %s: %t %v", id, found, err)
		}
	}
}

func TestScyllaExecutionProjectAutoRetiresOldPlacementBeforeFirstLease(t *testing.T) {
	f, claims, replacement := testFixedWorkerCoordinator(t)
	run, dispatch := projectAutoSubmit(t, f, "original-auto", true)
	if _, err := f.first.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	old := requireAutomaticOffer(t, f, run.ID, coordinatorRunner, 1)
	oldGuard := testWorkerClaimGuard(t, run.ID, 1)
	holdPreparedWorkerAuthority(t, f, claims, old, "old-worker", oldGuard, 15*time.Second)
	if err := f.peer.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, nil); err != nil {
		t.Fatal(err)
	}
	const alternate = "replacement-auto-machine"
	registerAutoFixtureRunner(t, f, alternate, strings.Repeat("d", 64), coordinatorProject)
	cursor := ProjectAutoCursor{bucket: projectAutoBucket(run.ID)}
	if err := f.peer.ReconcileProjectAuto(f.ctx, &cursor); err != nil {
		t.Fatal(err)
	}
	if requeued, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch); err != nil || requeued.ID != run.ID || requeued.Status != "queued" ||
		requeued.ExecutionContext.ExecutionRunnerID != "" || !requeued.QueueEnteredAt.Equal(run.QueueEnteredAt) {
		t.Fatalf("revoked placement did not return to original project order: %+v %v", requeued.ExecutionContext, err)
	}
	if ticket := f.ticket(t, run, FixedAdmissionReleased); ticket.Epoch != old.Epoch || ticket.Sequence != old.Sequence {
		t.Fatalf("original slot retirement changed receipt identity: %+v", ticket)
	}
	if _, err := f.first.runs.grantFixedWorkerClaim(f.ctx, oldGuard, time.Minute, time.Time{}); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("old prepared Worker grant crossed placement fence: %v", err)
	}
	if _, err := f.peer.PromoteNativeRunner(f.ctx, alternate); err != nil {
		t.Fatal(err)
	}
	newTicket := requireAutomaticOffer(t, f, run.ID, alternate, 2)
	guard := testWorkerClaimGuard(t, run.ID, 2)
	lease, err := replacement.Claim(f.ctx, newTicket, "new-worker", guard, 6*time.Second, time.Minute)
	if err != nil || !lease.Live || lease.Generation != 1 || lease.Ticket != newTicket {
		t.Fatalf("replacement could not claim original run: %+v %v", lease, err)
	}
	if err := f.peer.runners.SetRunnerSharedProjects(alternate, f.owner, nil); err != nil {
		t.Fatal(err)
	}
	if err := f.first.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, []string{coordinatorProject}); err != nil {
		t.Fatal(err)
	}
	cursor = ProjectAutoCursor{bucket: projectAutoBucket(run.ID)}
	if err := f.first.ReconcileProjectAuto(f.ctx, &cursor); err != nil {
		t.Fatal(err)
	}
	if _, err := f.first.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	if want := requireAutomaticOffer(t, f, run.ID, alternate, 2); want != newTicket {
		t.Fatalf("lease pin changed after authorization loss: %+v", want)
	}
}

func TestScyllaExecutionProjectAutoBoundedOrphanRepairAndRetry(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	runs := f.first.runs
	old := time.Now().Add(-3 * projectAutoStageWindow)
	var abandoned []runstore.Dispatch
	for i := range projectAutoPageSize + 2 {
		proposal, dispatch := projectAutoProposal(fmt.Sprintf("abandoned-auto-%03d", i), f.actor, true)
		id, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
		if err != nil {
			t.Fatal(err)
		}
		proposal.ID, proposal.QueueEnteredAt = id, old.Add(time.Duration(i)*time.Millisecond)
		if err := runs.stageProjectAutoCandidate(f.ctx, proposal, dispatch.DispatchKey); err != nil {
			t.Fatal(err)
		}
		abandoned = append(abandoned, dispatch)
	}
	auto, _ := projectAutoSubmit(t, f, "actual-after-orphans", true)
	if _, err := f.first.PromoteNativeRunner(f.ctx, coordinatorRunner); !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("first poll went beyond a bounded recovery page: %v", err)
	}
	first, err := runs.readDispatchCommand(f.ctx, abandoned[0].ProjectID, abandoned[0].DispatchKey)
	if err != nil || first.state != commandAbandoned {
		t.Fatalf("staged orphan was removed without a canonical fence: %q %v", first.state, err)
	}
	last := abandoned[len(abandoned)-1]
	if _, err := runs.readDispatchCommand(f.ctx, last.ProjectID, last.DispatchKey); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("promotion scanned beyond capped page: %v", err)
	}
	if _, err := f.peer.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	requireAutomaticOffer(t, f, auto.ID, coordinatorRunner, 1)
	stmt := "INSERT INTO " + runs.table + " (command_id,project_id,dispatch_key,command_state) VALUES (?,?,?,?) IF NOT EXISTS"
	if won, err := runs.cas(f.ctx, stmt, first.address, first.projectID, first.key, commandActive); err != nil || won {
		t.Fatalf("delayed original command inserted after its candidate was removed: %t %v", won, err)
	}
	retried, _ := projectAutoSubmit(t, f, abandoned[0].DispatchKey, true)
	if retried.ID != runIDPrefix+first.address || retried.QueueEnteredAt.UnixNano() <= first.autoAbandonedNS {
		t.Fatalf("new retry did not reuse the fenced key with a current candidate: %s %s", retried.ID, retried.QueueEnteredAt)
	}
}

func TestScyllaExecutionProjectAutoDeletedRunPreservesDispatchReceipt(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	run, dispatch := projectAutoSubmit(t, f, "deleted-settled-auto", true)
	if _, err := f.first.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	held := requireAutomaticOffer(t, f, run.ID, coordinatorRunner, 1)
	if err := f.first.runs.DeleteRun(run.ID); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("ordinary deletion accepted an unsettled automatic run: %v", err)
	}
	if _, err := f.first.runs.CancelUnstartedFixedRun(f.ctx, held, "fixture cancellation"); err != nil {
		t.Fatal(err)
	}
	released, err := f.first.releaseUnstarted(f.ctx, held)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.first.runs.SettleFixedRunAdmission(f.ctx, released, ""); err != nil {
		t.Fatal(err)
	}
	if err := f.first.queue.AckPending(f.ctx, released); err != nil {
		t.Fatal(err)
	}
	if err := f.first.runs.DeleteRun(run.ID); err != nil {
		t.Fatal(err)
	}
	assertHidden := func(t *testing.T) {
		t.Helper()
		if header, err := f.peer.runs.RunHeader(run.ID); err != nil || header.ID != "" {
			t.Fatalf("deleted automatic run was visible or corrupt in header read: %s %v", header.ID, err)
		}
		if access, found, err := f.peer.runs.RunAccess(run.ID); err != nil || found || access.ID != "" {
			t.Fatalf("deleted automatic run was visible or corrupt in access read: %t %v", found, err)
		}
		listed, err := f.peer.runs.ListExecutionRunHeaders(f.ctx, []string{coordinatorProject}, 0)
		checkListRunIDs(t, listed, err)
		if proof, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, run.ID); err != nil || !found ||
			proof.Ticket != released || proof.State != FixedAdmissionReleased || proof.Run.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto {
			t.Fatalf("deletion changed the authoritative automatic placement receipt: %+v %t %v", proof.Ticket, found, err)
		}
		if _, err := f.peer.runs.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
			t.Fatalf("dispatch lookup lost the automatic tombstone: %v", err)
		}
		if _, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
			t.Fatalf("dispatch replay reopened the automatic tombstone: %v", err)
		}
	}
	t.Run("retained_header", assertHidden)
	address, err := commandAddress(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.first.runs.query(f.ctx, "DELETE run_header FROM "+f.first.runs.table+" WHERE command_id=?", address).
		Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	t.Run("absent_header", assertHidden)
}

func TestScyllaExecutionProjectAutoCatalogPreservesCalendarAndRefusesLiveUpgrade(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
	for _, step := range plan[4:catalogIssueCalendarVersion] {
		receipt, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
			t.Fatal(err)
		}
		if err := db.seal(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != catalogIssueCalendarVersion || len(before.Pending) < 1 || before.Pending[0].Version != catalogProjectAutoVersion {
		t.Fatalf("expected an applied v20 catalog: %+v %v", before, err)
	}
	instances := EngineInstancesRepo{session: session, table: qualifiedTable(keyspace, engineInstanceTable)}
	const id = "existing-calendar-worker"
	if err := instances.HeartbeatInstance(ctx, runstore.Instance{InstanceID: id, Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if blocked, err := ApplyCatalog(ctx, session, keyspace, false); err == nil || !strings.Contains(err.Error(), "registered worker is still active") ||
		blocked.Version != before.Version || len(blocked.Attempts) != 0 {
		t.Fatalf("active v20 Worker did not prevent v21 preparation: %+v %v", blocked, err)
	}
	if err := instances.DeleteEngineInstance(id); err != nil {
		t.Fatal(err)
	}
	after, err := ApplyCatalog(ctx, session, keyspace, false)
	if err != nil || after.Version != after.TargetVersion || after.Version < catalogProjectAutoVersion || len(after.Pending) != 0 ||
		after.History[catalogProjectAutoVersion-1].Version != catalogProjectAutoVersion || !slices.Equal(before.History, after.History[:before.Version]) {
		t.Fatalf("v21 upgrade did not preserve v20 and earlier receipts: %+v %v", after, err)
	}
}

func stageUnobservedProjectAutoPlacement(t *testing.T, f coordinatorFixture, id string) runCommand {
	t.Helper()
	runner, err := f.first.runners.readRunner(f.ctx, coordinatorRunner, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.first.runs.placeProjectAuto(f.ctx, id, 0, coordinatorRunner, runner.sessionGeneration); err != nil {
		t.Fatal(err)
	}
	command, found, err := f.peer.runs.readFixedRunCommand(f.ctx, id)
	if err != nil || !found || command.fixedAdmission.Queued != nil || command.fixedAdmission.Held != nil {
		t.Fatalf("fixture unexpectedly observed a Runner ticket: %t %v", found, err)
	}
	return command
}

func TestScyllaExecutionProjectAutoCancellationRecoversUnobservedHeldReceipt(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	run, dispatch := projectAutoSubmit(t, f, "cancel-unobserved-auto", true)
	command := stageUnobservedProjectAutoPlacement(t, f, run.ID)
	epoch := command.fixedAdmission.Auto.Epoch
	queued, held, err := f.first.reserveProjectAuto(f.ctx, command.run, epoch, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.first.runs.beginProjectAutoRetirement(f.ctx, run.ID, coordinatorRunner, epoch); err != nil {
		t.Fatal(err)
	}
	// A cancellation wins against requeue after revocation was already
	// persisted. Both initiating callers stop before confirming either receipt.
	if _, err := f.peer.runs.requestProjectAutoCancellation(f.ctx, run.ID); err != nil {
		t.Fatal(err)
	}
	pending, err := f.peer.queue.Pending(f.ctx, coordinatorRunner, 8)
	if err != nil || !slices.Equal(pending, []FixedAdmissionTicket{held}) {
		t.Fatalf("fixture lost the Runner's pending held receipt: %+v %v", pending, err)
	}
	if _, err := f.peer.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	settled, found, err := f.first.runs.readFixedRunCommand(f.ctx, run.ID)
	if err != nil || !found {
		t.Fatalf("replacement lost pending cancellation: %t %v", found, err)
	}
	e := settled.fixedAdmission
	if settled.run.Status != "cancelled" || !settled.run.QueueEnteredAt.Equal(run.QueueEnteredAt) ||
		!e.Auto.Cancelled || e.Auto.Retiring || e.Queued == nil || *e.Queued != queued ||
		e.Held == nil || *e.Held != held || e.Settled == nil || !relatedRunTicket(held, *e.Settled, 1) {
		t.Fatalf("replacement did not settle the original held placement: %+v", e)
	}
	if after, err := f.peer.queue.Pending(f.ctx, coordinatorRunner, 8); err != nil || len(after) != 0 {
		t.Fatalf("settled placement left an unacknowledged Runner receipt: %+v %v", after, err)
	}
	assertFixedAdmissionLoad(t, f.ctx, f.peer.queue, coordinatorRunner, 0, 0)
	if repeated, err := f.first.CancelUnstarted(f.ctx, run.ID); err != nil || repeated.ID != run.ID ||
		repeated.Status != "cancelled" || repeated.Revision != settled.run.Revision {
		t.Fatalf("cancel replay changed the original terminal run: %s rev=%d %v", repeated.Status, repeated.Revision, err)
	}
	if replay, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch); err != nil || replay.ID != run.ID ||
		replay.Status != "cancelled" || replay.Revision != settled.run.Revision {
		t.Fatalf("dispatch replay requeued cancelled work: %s rev=%d %v", replay.Status, replay.Revision, err)
	}
	tail, _ := projectAutoSubmit(t, f, "following-unobserved-cancel", true)
	if _, err := f.first.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	requireAutomaticOffer(t, f, tail.ID, coordinatorRunner, 1)
}

func TestScyllaExecutionProjectAutoCancellationFencesDeferredOffer(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	unbound, _ := projectAutoSubmit(t, f, "cancel-unbound-auto", true)
	if cancelled, err := f.peer.CancelUnstarted(f.ctx, unbound.ID); err != nil || cancelled.Status != "cancelled" {
		t.Fatalf("could not cancel an unplaced automatic run: %s %v", cancelled.Status, err)
	}
	if err := f.first.runs.placeProjectAuto(f.ctx, unbound.ID, 0, coordinatorRunner, 1); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("a stale project evaluator could place an already cancelled run: %v", err)
	}

	staged, dispatch := projectAutoSubmit(t, f, "cancel-deferred-auto", true)
	old := stageUnobservedProjectAutoPlacement(t, f, staged.ID)
	if _, err := f.first.runs.requestProjectAutoCancellation(f.ctx, staged.ID); err != nil {
		t.Fatal(err)
	}
	cursor := ProjectAutoCursor{bucket: projectAutoBucket(staged.ID)}
	if err := f.peer.ReconcileProjectAuto(f.ctx, &cursor); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := f.peer.CancelUnstarted(f.ctx, staged.ID); err != nil || cancelled.Status != "cancelled" ||
		cancelled.ExecutionContext.ExecutionRunnerID != "" || !cancelled.QueueEnteredAt.Equal(staged.QueueEnteredAt) {
		t.Fatalf("could not cancel staged placement with no Runner receipt: %+v %v", cancelled.ExecutionContext, err)
	}
	if _, _, err := f.first.reserveProjectAuto(f.ctx, old.run, old.fixedAdmission.Auto.Epoch, 1); !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("a late Worker could reserve a slot for a cancelled placement: %v", err)
	}
	if _, visible, err := f.first.queue.ReadTicket(f.ctx, coordinatorRunner, staged.ID); err != nil || visible {
		t.Fatalf("cancellation left a live or synthetic Runner ticket: %t %v", visible, err)
	}
	if replay, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch); err != nil || replay.ID != staged.ID || replay.Status != "cancelled" {
		t.Fatalf("cancelled dispatch did not retain its original key and state: %s %v", replay.Status, err)
	}
	assertFixedAdmissionLoad(t, f.ctx, f.first.queue, coordinatorRunner, 0, 0)
}

func TestScyllaExecutionProjectAutoCancellationReconcilesTerminalPendingReceipt(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	run, _ := projectAutoSubmit(t, f, "cancel-terminal-pending-auto", true)
	command := stageUnobservedProjectAutoPlacement(t, f, run.ID)
	queued, held, err := f.first.reserveProjectAuto(f.ctx, command.run, command.fixedAdmission.Auto.Epoch, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.first.runs.AttachFixedRunTicket(f.ctx, queued); err != nil {
		t.Fatal(err)
	}
	if _, err := f.first.runs.ConfirmFixedRunHeld(f.ctx, held); err != nil {
		t.Fatal(err)
	}
	if _, err := f.first.runs.CancelUnstartedFixedRun(f.ctx, held, "fixture interrupted after terminal command"); err != nil {
		t.Fatal(err)
	}
	changes, err := f.peer.PromoteNativeRunner(f.ctx, coordinatorRunner)
	if err != nil || !slices.Equal(changes.Settled, []string{run.ID}) {
		t.Fatalf("replacement did not reconcile the terminal run's pending reservation: %+v %v", changes, err)
	}
	if proof, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, run.ID); err != nil || !found ||
		proof.State != FixedAdmissionReleased || proof.Run.Status != "cancelled" || !relatedRunTicket(held, proof.Ticket, 1) {
		t.Fatalf("terminal reconciliation did not keep the original release: %+v %t %v", proof.Ticket, found, err)
	}
	if pending, err := f.first.queue.Pending(f.ctx, coordinatorRunner, 8); err != nil || len(pending) != 0 {
		t.Fatalf("terminal run left a pending queue receipt: %+v %v", pending, err)
	}
	assertFixedAdmissionLoad(t, f.ctx, f.peer.queue, coordinatorRunner, 0, 0)
}

func TestScyllaExecutionProjectAutoCancellationArbitratesFirstLease(t *testing.T) {
	f, first, peer := testFixedWorkerCoordinator(t)
	old, _ := projectAutoSubmit(t, f, "cancel-prepared-worker", true)
	if _, err := f.first.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	held := requireAutomaticOffer(t, f, old.ID, coordinatorRunner, 1)
	guard := testWorkerClaimGuard(t, old.ID, 1)
	holdPreparedWorkerAuthority(t, f, first, held, "cancelled-worker", guard, 15*time.Second)
	if cancelled, err := f.peer.CancelUnstarted(f.ctx, old.ID); err != nil || cancelled.Status != "cancelled" {
		t.Fatalf("cancellation did not fence prepared Worker: %s %v", cancelled.Status, err)
	}
	if claim, found, err := f.first.runs.ReadCurrentFixedWorkerClaim(f.ctx, old.ID); err != nil || !found ||
		claim.Guard != guard || claim.Ticket != held || claim.State != FixedWorkerClaimAborted {
		t.Fatalf("cancellation lost its prepared-claim abort evidence: %+v %t %v", claim, found, err)
	}
	if _, err := f.first.runs.grantFixedWorkerClaim(f.ctx, guard, time.Minute, time.Time{}); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("old prepared Worker grant crossed terminal cancellation: %v", err)
	}

	running, _ := projectAutoSubmit(t, f, "granted-worker-keeps-original-slot", true)
	if _, err := f.first.PromoteNativeRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	held = requireAutomaticOffer(t, f, running.ID, coordinatorRunner, 1)
	guard = testWorkerClaimGuard(t, running.ID, 1)
	lease, err := peer.Claim(f.ctx, held, "winning-worker", guard, 6*time.Second, time.Minute)
	if err != nil || !lease.Live || lease.Generation != 1 {
		t.Fatalf("replacement did not acquire the first genuine lease: %+v %v", lease, err)
	}
	if _, err := f.first.CancelUnstarted(f.ctx, running.ID); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("unstarted cancellation crossed a committed Worker lease: %v", err)
	}
	if original := requireAutomaticOffer(t, f, running.ID, coordinatorRunner, 1); original != held {
		t.Fatalf("late cancellation changed the pinned Runner receipt: %+v", original)
	}
	assertFixedAdmissionLoad(t, f.ctx, f.peer.queue, coordinatorRunner, 0, 1)
}
