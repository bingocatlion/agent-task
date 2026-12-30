// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	coordinatorProject = "fixed-coordinator-project"
	coordinatorRunner  = "fixed-coordinator-runner"
)

type coordinatorFixture struct {
	ctx          context.Context
	first, peer  *FixedAdmissionCoordinator
	project      domain.Project
	owner, actor int64
	hash         string
}

func testFixedAdmissionCoordinator(t *testing.T) coordinatorFixture {
	t.Helper()
	return testFixedAdmissionCoordinatorWithReplication(t, 1)
}

func testFixedAdmissionCoordinatorWithReplication(t *testing.T, replication int) coordinatorFixture {
	t.Helper()
	ctx, session, keyspace, first, peer := testExecutionRunnersWithReplication(t, replication)
	owner := runnerAccount(t, first, "fixed-admission-owner")
	actor := runnerAccount(t, first, "fixed-admission-actor")
	project := domain.Project{ID: coordinatorProject, OwnerID: owner, Name: "Coordinator fixture",
		Members: []domain.ProjectMember{{UserID: actor, Role: domain.ProjectRoleMember}}}
	if err := first.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	hash := strings.Repeat("c", 64)
	now := time.Now().UTC()
	until := now.Add(10 * time.Minute)
	runner := domain.Runner{ID: coordinatorRunner, OwnerUserID: owner, SessionTokenHash: hash, SessionExpiresAt: &until,
		Status: domain.RunnerStatusOnline, LastSeenAt: &now, OS: "darwin", RunnerVersion: domain.RunnerVersionBoundWorkspaceIdentity, NativeSandboxAvailable: true,
		Runtimes: []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}}
	if err := first.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetRunnerSharedProjects(coordinatorRunner, owner, []string{coordinatorProject}); err != nil {
		t.Fatal(err)
	}
	if err := first.SetOwnedRunnerRunLimit(ctx, coordinatorRunner, actor, 0); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("project member changed a Runner owner's limit: %v", err)
	}
	if err := first.SetOwnedRunnerRunLimit(ctx, coordinatorRunner, owner, 1); err != nil {
		t.Fatal(err)
	}
	left, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	right, err := OpenRunsRepo(ctx, peer.session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	a, err := OpenFixedAdmissionCoordinator(ctx, session, keyspace, left, first)
	if err != nil {
		t.Fatal(err)
	}
	b, err := OpenFixedAdmissionCoordinator(ctx, peer.session, keyspace, right, peer)
	if err != nil {
		t.Fatal(err)
	}
	return coordinatorFixture{ctx: ctx, first: a, peer: b, project: project, owner: owner, actor: actor, hash: hash}
}

func coordinatorRun(key string, actor int64) (domain.Run, runstore.Dispatch) {
	dispatch := runstore.Dispatch{ProjectID: coordinatorProject, DispatchKey: key, Fingerprint: strings.Repeat("a", 64)}
	proposed := scyllaRunFixture(coordinatorProject)
	proposed.Status = "queued"
	proposed.ExecutionContext.ResponsibleUserID = actor
	proposed.ExecutionContext.ExecutionRunnerID = coordinatorRunner
	proposed.WorkflowSnapshot.SandboxSnapshot = domain.RunnerSandbox(domain.SandboxProfile{ID: "native-fixture", Name: "Native fixture", Driver: domain.SandboxDriverNative})
	return proposed, dispatch
}

func (f coordinatorFixture) submit(t *testing.T, key string, actor int64) domain.Run {
	t.Helper()
	proposed, dispatch := coordinatorRun(key, actor)
	run, created, err := f.first.Submit(f.ctx, proposed, dispatch)
	if err != nil || !created || run.Status != "queued" {
		t.Fatalf("fixed submit %s: created=%t status=%q err=%v", key, created, run.Status, err)
	}
	return run
}

func (f coordinatorFixture) ticket(t *testing.T, run domain.Run, state string) FixedAdmissionTicket {
	t.Helper()
	ticket, found, err := f.peer.queue.ReadTicket(f.ctx, coordinatorRunner, run.ID)
	if err != nil || !found || ticket.State != state {
		t.Fatalf("Runner ticket %s: found=%t state=%q expected=%q err=%v", run.ID, found, ticket.State, state, err)
	}
	return ticket
}

func (f coordinatorFixture) state(t *testing.T, runID, state, status string) {
	t.Helper()
	current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, runID)
	if err != nil || !found || current.State != state || current.Run.Status != status {
		t.Fatalf("run %s: found=%t admission=%q status=%q, wanted=%q/%q err=%v", runID, found, current.State, current.Run.Status, state, status, err)
	}
}

func TestScyllaExecutionFixedAdmissionSubmitTiming(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	for _, name := range []string{"summary", "detailed"} {
		t.Run(name, func(t *testing.T) {
			proposed, dispatch := coordinatorRun("coordinator-timing-"+name, f.actor)
			_, miss, err := f.first.CheckFixedDispatchReplay(f.ctx, dispatch)
			if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil {
				t.Fatalf("fresh ordinary dispatch did not obtain a replay miss: %v", err)
			}
			var stages []string
			elapsedByStage := make(map[string]time.Duration)
			ctx := WithFixedAdmissionSubmitTiming(f.ctx, func(stage string, elapsed time.Duration) {
				if elapsed < 0 {
					t.Fatalf("negative duration for %s: %s", stage, elapsed)
				}
				if strings.HasPrefix(stage, "target_opening_") || strings.HasPrefix(stage, "target_closing_") {
					return
				}
				stages = append(stages, stage)
				elapsedByStage[stage] = elapsed
			})
			want := []string{"target", "target_opening", "target_project_accounts", "target_closing", "command"}
			commandStages := []string{"command_index_candidate", "command_index_bucket", "command_insert_cas"}
			attachStages := []string{"attach_command_read", "attach_command_cas", "attach_index_prune"}
			if name == "detailed" {
				ctx = WithFixedAdmissionSubmitDetails(ctx)
				want = append(want, commandStages...)
				want = append(want, "enqueue_wait", "enqueue_batch", "enqueue_head", "enqueue_cas")
			}
			want = append(want, "enqueue", "attach")
			if name == "detailed" {
				want = append(want, attachStages...)
			}
			run, created, err := f.first.SubmitPreparedDispatch(ctx, proposed, dispatch, nil, miss)
			if err != nil || !created || run.Status != "queued" {
				t.Fatalf("timed submit: created=%t status=%q err=%v", created, run.Status, err)
			}
			if !slices.Equal(stages, want) {
				t.Fatalf("submit stages = %v, want %v", stages, want)
			}
			if name == "detailed" {
				for parent, details := range map[string][]string{"command": commandStages, "attach": attachStages} {
					var measured time.Duration
					for _, stage := range details {
						if elapsedByStage[stage] <= 0 {
							t.Fatalf("stage %s was not measured", stage)
						}
						measured += elapsedByStage[stage]
					}
					if measured > elapsedByStage[parent] {
						t.Fatalf("%s details %v exceeded the total %v", parent, measured, elapsedByStage[parent])
					}
				}
			}
			f.ticket(t, run, FixedAdmissionQueued)
		})
	}
}

func TestFixedAdmissionStorageTimingAggregatesParallelIndexAttempts(t *testing.T) {
	var stages []string
	var elapsed []time.Duration
	ctx := WithFixedAdmissionSubmitTiming(t.Context(), func(stage string, duration time.Duration) {
		stages = append(stages, stage)
		elapsed = append(elapsed, duration)
	})
	if quiet, timing := withFixedAdmissionStorageTiming(ctx, fixedAdmissionCommandTiming); quiet != ctx || timing != nil {
		t.Fatal("summary observer enabled storage details")
	}
	ctx, measured := withFixedAdmissionStorageTiming(WithFixedAdmissionSubmitDetails(ctx), fixedAdmissionCommandTiming)
	measured.recordRunIndex([]fixedAdmissionStorageTimings{
		{fixedStorageIndexCandidate: 4 * time.Millisecond, fixedStorageIndexBucket: 1 * time.Millisecond},
		{fixedStorageIndexCandidate: 2 * time.Millisecond, fixedStorageIndexBucket: 5 * time.Millisecond},
	})
	measured.recordRunIndex([]fixedAdmissionStorageTimings{
		{fixedStorageIndexCandidate: 3 * time.Millisecond, fixedStorageIndexBucket: 1 * time.Millisecond},
		{fixedStorageIndexCandidate: 1 * time.Millisecond, fixedStorageIndexBucket: 2 * time.Millisecond},
	})
	measured.report(ctx)
	if !slices.Equal(stages, []string{"command_index_candidate", "command_index_bucket"}) ||
		!slices.Equal(elapsed, []time.Duration{5 * time.Millisecond, 6 * time.Millisecond}) {
		t.Fatalf("expected one pair of durations per attempt, aggregated by stage, got %v %v", stages, elapsed)
	}
}

func TestScyllaExecutionFixedAdmissionCoordinatorFIFOAndPendingRecovery(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	first := f.submit(t, "coordinator-first", f.actor)
	second := f.submit(t, "coordinator-second", f.actor)
	head := f.ticket(t, first, FixedAdmissionQueued)
	tail := f.ticket(t, second, FixedAdmissionQueued)
	if head.Sequence >= tail.Sequence {
		t.Fatal("Runner assigned a later sequence to the older run")
	}

	// The first coordinator stops after the Runner LWT but before publishing
	// the hold to its run. The second reconciles the pending receipt.
	held, err := f.first.queue.Reserve(f.ctx, head, 1, admissionOperation(first.ID, head.Epoch, "reserve"))
	if err != nil || held.State != FixedAdmissionHeld {
		t.Fatalf("commit first reservation without applying it to the run: %v", err)
	}
	f.state(t, first.ID, FixedAdmissionQueued, "queued")
	var workers errgroup.Group
	for _, scheduler := range []*FixedAdmissionCoordinator{f.first, f.peer} {
		workers.Go(func() error {
			_, err := scheduler.PromoteRunner(f.ctx, coordinatorRunner)
			return err
		})
	}
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	f.state(t, first.ID, FixedAdmissionHeld, "running")
	f.state(t, second.ID, FixedAdmissionQueued, "queued")
	load, err := f.peer.queue.Load(f.ctx, coordinatorRunner)
	if err != nil || load.OccupiedRuns != 1 || load.QueuedRuns != 1 {
		t.Fatalf("concurrent promoters exceeded quota or lost the queue: %+v %v", load, err)
	}
	if _, err := f.peer.releaseUnstarted(f.ctx, held); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("nonterminal run released a reserved slot: %v", err)
	}
	if err := f.peer.runs.TryAcquireRunLease(first.ID, "unauthorized-worker", 0, time.Minute); err == nil {
		t.Fatal("fixed admission accidentally enabled the legacy Worker lease")
	}
	if _, err := f.peer.CancelUnstarted(f.ctx, first.ID); err != nil {
		t.Fatal(err)
	}
	f.state(t, first.ID, FixedAdmissionReleased, "cancelled")
	changes, err := f.first.PromoteRunner(f.ctx, coordinatorRunner)
	if err != nil || !slices.Equal(changes.Promoted, []string{second.ID}) {
		t.Fatalf("released slot did not advance the original next run: %+v %v", changes, err)
	}
	f.state(t, second.ID, FixedAdmissionHeld, "running")
	proposed, dispatch := coordinatorRun("coordinator-first", f.actor)
	replay, created, err := f.peer.Submit(f.ctx, proposed, dispatch)
	if err != nil || created || replay.ID != first.ID || replay.Status != "cancelled" {
		t.Fatalf("same dispatch did not return original terminal run: created=%t status=%q err=%v", created, replay.Status, err)
	}
	pending, err := f.peer.queue.Pending(f.ctx, coordinatorRunner, 16)
	if err != nil || len(pending) != 0 {
		t.Fatalf("reconciled Runner receipts still pending: %v %v", pending, err)
	}
}

func TestScyllaExecutionFixedAdmissionCoordinatorOfflineAndRevokedFIFO(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	first := f.submit(t, "offline-revoked-head", f.actor)
	tail := f.submit(t, "offline-eligible-tail", f.owner)
	head := f.ticket(t, first, FixedAdmissionQueued)
	now := time.Now().UTC()
	if err := f.peer.runners.MarkRunnerOfflineForSession(coordinatorRunner, f.hash, now); err != nil {
		t.Fatal(err)
	}
	changes, err := f.first.PromoteRunner(f.ctx, coordinatorRunner)
	if err != nil || len(changes.Promoted)+len(changes.Settled) != 0 || f.ticket(t, first, FixedAdmissionQueued) != head {
		t.Fatalf("offline Runner changed the original FIFO coordinate: %+v %v", changes, err)
	}
	project, found, err := f.peer.runners.projects.ReadProject(f.ctx, f.project.ID)
	if err != nil || !found {
		t.Fatalf("read current project before changing its roster: found=%t err=%v", found, err)
	}
	for i := range project.Members {
		if project.Members[i].UserID == f.actor {
			project.Members[i].Role = domain.ProjectRoleViewer
		}
	}
	if err := f.peer.runners.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	runtimes := []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}
	if err := f.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, f.hash, runtimes, "0.14.0", true, now.Add(time.Second), now.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	changes, err = f.first.PromoteRunner(f.ctx, coordinatorRunner)
	if err != nil || !slices.Equal(changes.Settled, []string{first.ID}) || !slices.Equal(changes.Promoted, []string{tail.ID}) {
		t.Fatalf("revoked head blocked eligible successor or consumed quota: %+v %v", changes, err)
	}
	current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, first.ID)
	if err != nil || !found || current.State != FixedAdmissionRejected || !domain.TerminalRunStatus(current.Run.Status) {
		t.Fatalf("membership revocation did not settle the original run: found=%t state=%q status=%q err=%v", found, current.State, current.Run.Status, err)
	}
	f.ticket(t, first, FixedAdmissionRejected)
	f.state(t, tail.ID, FixedAdmissionHeld, "running")
	proposed, dispatch := coordinatorRun("denied-viewer", f.actor)
	if _, _, err := f.peer.Submit(f.ctx, proposed, dispatch); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("revoked writer admitted a new run: %v", err)
	}
}

func TestScyllaExecutionFixedAdmissionTargetAuthorityPrecedence(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	memberRun, _ := coordinatorRun("target-member", f.actor)
	ownerRun, _ := coordinatorRun("target-owner", f.owner)
	for _, run := range []domain.Run{memberRun, ownerRun} {
		if limit, err := f.first.targetLimit(f.ctx, run); err != nil || limit != 1 {
			t.Fatalf("authorized target for actor %d: limit=%d err=%v", run.ExecutionContext.ResponsibleUserID, limit, err)
		}
	}

	// The project roster continues to authorize both IDs. Make the account
	// authority deny the actor and fail independently for the Runner owner.
	accounts := f.peer.runners.accounts
	if err := accounts.query(f.ctx, "DELETE FROM "+accounts.table+" WHERE account_id=?", f.actor).
		Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if err := accounts.query(f.ctx, "UPDATE "+accounts.table+" SET account_state=? WHERE account_id=?", "invalid-state", f.owner).
		Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.first.targetLimit(f.ctx, memberRun); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("actor denial lost precedence over the distinct owner error: %v", err)
	}
	if _, err := f.first.targetLimit(f.ctx, ownerRun); !errors.Is(err, accountstore.ErrIdentityMismatch) {
		t.Fatalf("shared actor and owner did not fail closed on its account error: %v", err)
	}
}

func TestScyllaExecutionFixedAdmissionCoordinatorLateHoldCannotResumeCancelledRun(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	run := f.submit(t, "cancel-before-hold", f.actor)
	ticket := f.ticket(t, run, FixedAdmissionQueued)
	if _, err := f.first.runs.CancelUnstartedFixedRun(f.ctx, ticket, "fixture cancellation"); err != nil {
		t.Fatal(err)
	}
	held, err := f.peer.queue.Reserve(f.ctx, ticket, 1, admissionOperation(run.ID, ticket.Epoch, "reserve"))
	if err != nil || held.State != FixedAdmissionHeld {
		t.Fatalf("fixture could not commit the in-flight Runner reservation: %v", err)
	}
	if _, err := f.first.PromoteRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	f.state(t, run.ID, FixedAdmissionReleased, "cancelled")
	load, err := f.peer.queue.Load(f.ctx, coordinatorRunner)
	if err != nil || load.OccupiedRuns != 0 {
		t.Fatalf("late hold could neither execute nor retain capacity: %+v %v", load, err)
	}
	if _, err := f.peer.runs.ConfirmFixedRunHeld(f.ctx, held); err == nil {
		current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, run.ID)
		if err != nil || !found || current.Run.Status != "cancelled" {
			t.Fatal("superseded reservation acknowledgment revived a canceled run")
		}
	}
}

func TestScyllaExecutionFixedAdmissionReplayAttachesPreparedRunBeforeAcknowledgment(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	proposed, dispatch := coordinatorRun("replay-prepared-dispatch", f.actor)
	run, created, err := f.first.runs.CreateFixedAdmissionRun(f.ctx, proposed, dispatch)
	if err != nil || !created {
		t.Fatalf("commit original prepared dispatch: created=%t err=%v", created, err)
	}
	wrong := dispatch
	wrong.Fingerprint = strings.Repeat("b", 64)
	if _, err := f.peer.ReplayFixedDispatch(f.ctx, wrong); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("mismatched replay handled a prepared dispatch: %v", err)
	}
	f.state(t, run.ID, FixedRunAwaitingTicket, "queued")
	if _, found, err := f.peer.queue.ReadTicket(f.ctx, coordinatorRunner, run.ID); err != nil || found {
		t.Fatalf("mismatched replay admitted a prepared dispatch: found=%t err=%v", found, err)
	}
	group, ctx := errgroup.WithContext(f.ctx)
	results := make([]domain.Run, 2)
	for i, coordinator := range []*FixedAdmissionCoordinator{f.first, f.peer} {
		group.Go(func() error {
			var err error
			results[i], err = coordinator.ReplayFixedDispatch(ctx, dispatch)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
	for _, replay := range results {
		if replay.ID != run.ID || replay.Revision <= run.Revision {
			t.Fatalf("replay acknowledged without the exact attached ticket: %+v", replay)
		}
	}
	f.state(t, run.ID, FixedAdmissionQueued, "queued")
	if got := f.ticket(t, run, FixedAdmissionQueued); got.Sequence != 1 {
		t.Fatalf("replays allocated a second queue sequence: %+v", got)
	}
	load, err := f.peer.queue.Load(f.ctx, coordinatorRunner)
	if err != nil || load.QueuedRuns != 1 || load.OccupiedRuns != 0 {
		t.Fatalf("replay did not attach exactly one queued ticket: %+v %v", load, err)
	}
}

func TestScyllaExecutionFixedAdmissionCoordinatorRecoversPreparedRunBeforeEnqueue(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	proposed, dispatch := coordinatorRun("prepared-before-enqueue", f.actor)
	// The first API connection only makes the prepared command durable.
	// The peer scheduler receives no retry request or original run ID.
	run, created, err := f.first.runs.CreateFixedAdmissionRun(f.ctx, proposed, dispatch)
	if err != nil || !created {
		t.Fatalf("commit prepared run without enqueue: %t %v", created, err)
	}
	if _, found, err := f.peer.queue.ReadTicket(f.ctx, coordinatorRunner, run.ID); err != nil || found {
		t.Fatalf("prepared run already appears in the Runner queue: found=%t err=%v", found, err)
	}
	prepared, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, run.ID)
	if err != nil || !found || prepared.State != FixedRunAwaitingTicket {
		t.Fatalf("read original prepared run: found=%t state=%q err=%v", found, prepared.State, err)
	}
	changes, err := f.peer.PromoteRunner(f.ctx, coordinatorRunner)
	if err != nil || !slices.Equal(changes.Promoted, []string{run.ID}) {
		t.Fatalf("peer lost the run across the pre-enqueue interruption: %+v %v", changes, err)
	}
	f.state(t, run.ID, FixedAdmissionHeld, "running")
	again, err := f.first.PromoteRunner(f.ctx, coordinatorRunner)
	if err != nil || len(again.Promoted)+len(again.Settled) != 0 {
		t.Fatalf("the old prepared projection allocated twice: %+v %v", again, err)
	}
	list, err := f.peer.runs.ListExecutionRunHeaders(f.ctx, []string{coordinatorProject}, 0)
	if err != nil || len(list) != 1 || list[0].ID != run.ID {
		t.Fatalf("prepared shadow projection leaked into the project list: %+v %v", list, err)
	}
}

func TestScyllaExecutionFixedAdmissionCoordinatorRecoversAckAfterRunDeletion(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	run := f.submit(t, "deleted-before-admission-ack", f.actor)
	tail := f.submit(t, "following-deleted-run", f.actor)
	ticket := f.ticket(t, run, FixedAdmissionQueued)
	held, err := f.first.queue.Reserve(f.ctx, ticket, 1, admissionOperation(run.ID, ticket.Epoch, "reserve"))
	if err != nil {
		t.Fatal(err)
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
	if err := f.first.runs.DeleteRun(run.ID); err != nil {
		t.Fatal(err)
	}
	pending, err := f.peer.queue.Pending(f.ctx, coordinatorRunner, 8)
	if err != nil || len(pending) != 1 || pending[0] != released {
		t.Fatalf("fixture lost the unacknowledged released receipt: %+v %v", pending, err)
	}
	changes, err := f.peer.PromoteRunner(f.ctx, coordinatorRunner)
	if err != nil || !slices.Equal(changes.Promoted, []string{tail.ID}) {
		t.Fatalf("deleted run blocked reconciliation of the original queue: %+v %v", changes, err)
	}
	f.state(t, tail.ID, FixedAdmissionHeld, "running")
	_, dispatch := coordinatorRun("deleted-before-admission-ack", f.actor)
	if _, err := f.peer.runs.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("settled evidence exposed the deleted run as active: %v", err)
	}
}

func TestScyllaExecutionBoundedAdmissionRecoversOnlyFixedNative(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	auto, _ := projectAutoSubmit(t, f, "bounded-automatic", true)
	if changes, err := f.peer.PromoteBoundedNativeRunner(f.ctx, coordinatorRunner); err != nil ||
		len(changes.Promoted)+len(changes.Settled) != 0 {
		t.Fatalf("bounded promotion reached the automatic queue: %+v %v", changes, err)
	}
	if current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, auto.ID); err != nil || !found || current.RunnerID != "" {
		t.Fatalf("bounded scheduler touched automatic placement: %+v %v", current.Ticket, err)
	}
	proposed, dispatch := projectAutoProposal("bounded-prepared", f.actor, false)
	run, created, err := f.first.runs.CreateFixedAdmissionRun(f.ctx, proposed, dispatch)
	if err != nil || !created {
		t.Fatalf("prepare native run: %t %v", created, err)
	}
	changes, err := f.peer.PromoteBoundedNativeRunner(f.ctx, coordinatorRunner)
	if err != nil || !slices.Equal(changes.Promoted, []string{run.ID}) || len(changes.Settled) != 0 {
		t.Fatalf("bounded prepared recovery: %+v %v", changes, err)
	}
	f.state(t, run.ID, FixedAdmissionHeld, "running")
	if current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, auto.ID); err != nil || !found || current.RunnerID != "" {
		t.Fatalf("bounded scheduler touched automatic placement: %+v %v", current.Ticket, err)
	}
}

func TestScyllaExecutionBoundedAdmissionLeavesForeignWorkUntouched(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	// The approval-only command must neither acquire a new queue entry nor
	// be attached from a queue hint if the submitter died between writes.
	proposed, dispatch := coordinatorRun("bounded-foreign", f.actor)
	foreign, created, err := f.first.runs.CreateFixedAdmissionRun(f.ctx, proposed, dispatch)
	if err != nil || !created {
		t.Fatalf("prepare foreign run: %t %v", created, err)
	}
	guarded := func() {
		t.Helper()
		changes, err := f.peer.PromoteBoundedNativeRunner(f.ctx, coordinatorRunner)
		if err != nil || len(changes.Promoted)+len(changes.Settled) != 0 {
			t.Fatalf("bounded scheduler changed protected work: %+v %v", changes, err)
		}
	}
	guarded()
	if _, found, err := f.peer.queue.ReadTicket(f.ctx, coordinatorRunner, foreign.ID); err != nil || found {
		t.Fatalf("foreign preparation enqueued: found=%t %v", found, err)
	}
	head, err := f.first.enqueueFixedRun(f.ctx, foreign)
	if err != nil {
		t.Fatal(err)
	}
	tail, _ := projectAutoSubmit(t, f, "bounded-behind-foreign", false)
	guarded()
	f.state(t, foreign.ID, FixedRunAwaitingTicket, "queued")
	f.ticket(t, tail, FixedAdmissionQueued)
	if _, err := f.first.attachFixedTicket(f.ctx, head); err != nil {
		t.Fatal(err)
	}
	held, err := f.first.queue.Reserve(f.ctx, head, 1, admissionOperation(foreign.ID, head.Epoch, "reserve"))
	if err != nil {
		t.Fatal(err)
	}
	guarded()
	f.state(t, foreign.ID, FixedAdmissionQueued, "queued")
	pending, err := f.peer.queue.Pending(f.ctx, coordinatorRunner, 8)
	if err != nil || len(pending) != 1 || pending[0] != held {
		t.Fatalf("foreign pending receipt changed: %+v %v", pending, err)
	}
	f.ticket(t, tail, FixedAdmissionQueued)
	changes, err := f.first.PromoteRunner(f.ctx, coordinatorRunner)
	if err != nil || !slices.Equal(changes.Promoted, []string{foreign.ID}) {
		t.Fatalf("general scheduler lost pending work: %+v %v", changes, err)
	}
}

func TestScyllaExecutionPinnedAdmissionPreservesOtherNativeWork(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	proposed, dispatch := projectAutoProposal("other-native", f.actor, false)
	other, created, err := f.first.runs.CreateFixedAdmissionRun(f.ctx, proposed, dispatch)
	if err != nil || !created {
		t.Fatalf("prepare native run: %t %v", created, err)
	}
	_, pinnedDispatch := projectAutoProposal("pinned-native", f.actor, false)
	pin, err := RunIDForDispatch(pinnedDispatch.ProjectID, pinnedDispatch.DispatchKey)
	if err != nil {
		t.Fatal(err)
	}
	unchanged := func() {
		t.Helper()
		changes, err := f.peer.PromotePinnedNativeRunner(f.ctx, coordinatorRunner, pin)
		if err != nil || len(changes.Promoted)+len(changes.Settled) != 0 {
			t.Fatalf("pinned Worker advanced shared queue: %+v %v", changes, err)
		}
	}
	unchanged()
	if _, found, err := f.peer.queue.ReadTicket(f.ctx, coordinatorRunner, other.ID); err != nil || found {
		t.Fatalf("unrelated preparation enqueued: found=%t %v", found, err)
	}
	head, err := f.first.enqueueFixedRun(f.ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	tail, _ := projectAutoSubmit(t, f, "pinned-native", false)
	if tail.ID != pin {
		t.Fatal("submitted Run differs from pin")
	}
	unchanged()
	f.state(t, other.ID, FixedRunAwaitingTicket, "queued")
	f.ticket(t, tail, FixedAdmissionQueued)
	if _, err := f.first.attachFixedTicket(f.ctx, head); err != nil {
		t.Fatal(err)
	}
	held, err := f.first.queue.Reserve(f.ctx, head, 1, admissionOperation(other.ID, head.Epoch, "reserve"))
	if err != nil {
		t.Fatal(err)
	}
	unchanged()
	f.state(t, other.ID, FixedAdmissionQueued, "queued")
	pending, err := f.peer.queue.Pending(f.ctx, coordinatorRunner, 8)
	if err != nil || len(pending) != 1 || pending[0] != held {
		t.Fatalf("foreign pending receipt changed: %+v %v", pending, err)
	}
	changes, err := f.peer.PromotePinnedNativeRunner(f.ctx, coordinatorRunner, other.ID)
	if err != nil || !slices.Equal(changes.Promoted, []string{other.ID}) {
		t.Fatalf("matching pin lost recovery: %+v %v", changes, err)
	}
	f.state(t, other.ID, FixedAdmissionHeld, "running")
	f.ticket(t, tail, FixedAdmissionQueued)
}
