// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func prepareWorkerGuardFixture(t *testing.T, f coordinatorFixture, key string) (domain.Run, FixedAdmissionTicket, *WorkerClaimGuards, *WorkerClaimGuards) {
	t.Helper()
	run := f.submit(t, key, f.actor)
	if _, err := f.first.PromoteRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	held := f.ticket(t, run, FixedAdmissionHeld)
	first, err := OpenWorkerClaimGuards(f.first.runners.projects, f.first.runners, f.first.runs)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := OpenWorkerClaimGuards(f.peer.runners.projects, f.peer.runners, f.peer.runs)
	if err != nil {
		t.Fatal(err)
	}
	return run, held, first, peer
}

func prepareWorkerGuardOperation(t *testing.T, f coordinatorFixture, held FixedAdmissionTicket, epoch int64) WorkerClaimGuard {
	t.Helper()
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	guard := WorkerClaimGuard{RunID: held.RunID, OperationID: op, Epoch: epoch}
	claim, err := f.first.runs.PrepareFixedWorkerClaim(f.ctx, held, "guard-fixture-worker", guard, 20*time.Second)
	if err != nil || claim.State != FixedWorkerClaimPrepared {
		t.Fatalf("prepare Worker claim state=%q error=%v", claim.State, err)
	}
	return guard
}

func assertWorkerGuardDecision(t *testing.T, f coordinatorFixture, guard WorkerClaimGuard, expected string) {
	t.Helper()
	claim, found, err := f.peer.runs.ReadFixedWorkerClaim(f.ctx, guard)
	if err != nil || !found || claim.State != expected || claim.Generation != 0 || claim.Live {
		t.Fatalf("claim state=%q found=%t generation=%d live=%t error=%v", claim.State, found, claim.Generation, claim.Live, err)
	}
}

func assertStoredWorkerGuard(t *testing.T, f coordinatorFixture, row workerClaimGuardRow, guard *WorkerClaimGuard) {
	t.Helper()
	raw, err := row.read(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if guard == nil {
		if raw != nil {
			t.Fatal("a settled authority mutation retained the Worker claim marker")
		}
		return
	}
	payload, err := encodeWorkerClaimGuard(*guard)
	if err != nil || !bytes.Equal(raw, payload) {
		t.Fatalf("stored Worker guard did not match its exact operation: %v", err)
	}
}

func TestScyllaExecutionWorkerClaimProjectGuardWrites(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	if _, err := OpenWorkerClaimGuards(f.first.runners.projects, f.first.runners, f.peer.runs); err == nil {
		t.Fatal("Worker claim guard accepted an unrelated run session")
	}
	foreign := *f.first.runs
	foreign.table = qualifiedTable("unrelated_execution", runCommandTable)
	if _, err := OpenWorkerClaimGuards(f.first.runners.projects, f.first.runners, &foreign); err == nil {
		t.Fatal("Worker claim guard accepted an unrelated execution keyspace")
	}
	_, held, first, peer := prepareWorkerGuardFixture(t, f, "worker-guard-project")
	guard := prepareWorkerGuardOperation(t, f, held, 1)
	projectRepo := f.peer.runners.projects
	projectRow := workerClaimGuardRow{projectRepo.session, projectRepo.projects, "project_id", coordinatorProject}
	if err := first.AcquireProject(f.ctx, guard, coordinatorProject, f.actor, f.owner); err != nil {
		t.Fatal(err)
	}

	project, found := projectRepo.Project(coordinatorProject)
	if !found {
		t.Fatal("fixture project missing")
	}
	project.Name = "Renamed without changing the roster"
	project.Members = nil
	owner := repositorystore.Actor{UserID: f.owner}
	if err := projectRepo.PutProjectForRepositoryActor(project, owner); err != nil {
		t.Fatal(err)
	}
	assertWorkerGuardDecision(t, f, guard, FixedWorkerClaimPrepared)
	assertStoredWorkerGuard(t, f, projectRow, &guard)

	project, _ = projectRepo.Project(coordinatorProject)
	project.Members = []domain.ProjectMember{{UserID: f.actor, Role: domain.ProjectRoleViewer}}
	if err := projectRepo.PutProjectForRepositoryActor(project, owner); err != nil {
		t.Fatal(err)
	}
	assertWorkerGuardDecision(t, f, guard, FixedWorkerClaimAborted)
	assertStoredWorkerGuard(t, f, projectRow, nil)
	if err := first.AcquireProject(f.ctx, guard, coordinatorProject, f.actor, f.owner); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("demoted project viewer could acquire the Worker guard: %v", err)
	}

	project, _ = projectRepo.Project(coordinatorProject)
	project.Members = []domain.ProjectMember{{UserID: f.actor, Role: domain.ProjectRoleMember}}
	if err := projectRepo.PutProject(project); err != nil {
		t.Fatal(err)
	}
	// A process reads the first prepare then resumes after its recovery has
	// already removed the marker. The next claim repairs the stale projector.
	if err := first.AcquireProject(f.ctx, guard, coordinatorProject, f.actor, f.owner); err != nil {
		t.Fatal(err)
	}
	next := prepareWorkerGuardOperation(t, f, held, 2)
	if err := peer.AcquireProject(f.ctx, next, coordinatorProject, f.actor, f.owner); err != nil {
		t.Fatal(err)
	}
	if err := first.ReleaseProject(f.ctx, guard, coordinatorProject); err != nil {
		t.Fatal(err)
	}
	assertStoredWorkerGuard(t, f, projectRow, &next)
	assertWorkerGuardDecision(t, f, next, FixedWorkerClaimPrepared)

	archive := time.Now().UTC()
	if err := projectRepo.SetProjectArchived(coordinatorProject, &archive, f.owner); err != nil {
		t.Fatal(err)
	}
	assertStoredWorkerGuard(t, f, projectRow, nil)
	assertWorkerGuardDecision(t, f, next, FixedWorkerClaimAborted)
	if err := first.AcquireProject(f.ctx, next, coordinatorProject, f.actor, f.owner); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("archived project could acquire the Worker guard: %v", err)
	}
}

func TestScyllaExecutionWorkerClaimRunnerGuardWrites(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	run, held, first, peer := prepareWorkerGuardFixture(t, f, "worker-guard-runner")
	guard := prepareWorkerGuardOperation(t, f, held, 1)
	peerRunners := f.peer.runners
	runnerRow := workerClaimGuardRow{peerRunners.session, peerRunners.registry, "runner_id", coordinatorRunner}
	owner, err := first.RunnerOwner(f.ctx, coordinatorRunner)
	if err != nil || owner != f.owner {
		t.Fatalf("private Runner owner %d: %v", owner, err)
	}
	expiry, err := first.AcquireRunner(f.ctx, guard, run, owner)
	if err != nil || expiry.IsZero() {
		t.Fatalf("could not guard Runner session: expiry=%v error=%v", expiry, err)
	}

	terminal := []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}
	now := time.Now().UTC()
	for i := range 3 {
		seen := now.Add(time.Duration(i) * time.Millisecond)
		err := peerRunners.RunnerHeartbeatForSession(coordinatorRunner, f.hash, terminal, "0.14.0", true, seen, expiry.Add(time.Minute))
		if err != nil {
			t.Fatalf("healthy heartbeat %d was blocked: %v", i, err)
		}
	}
	if err := peerRunners.SetOwnedRunnerRunLimit(f.ctx, coordinatorRunner, owner, 2); err != nil {
		t.Fatal(err)
	}
	extended, err := peer.AcquireRunner(f.ctx, guard, run, owner)
	if err != nil || !extended.After(expiry) {
		t.Fatalf("healthy heartbeat did not replace session deadline: %v %v", extended, err)
	}
	assertStoredWorkerGuard(t, f, runnerRow, &guard)
	assertWorkerGuardDecision(t, f, guard, FixedWorkerClaimPrepared)

	runner, found := peerRunners.Runner(coordinatorRunner)
	if !found {
		t.Fatal("fixture Runner missing")
	}
	runner.SessionTokenHash = strings.Repeat("d", 64)
	runner.SessionExpiresAt = &extended
	if err := peerRunners.RegisterRunner(runner, true); err != nil {
		t.Fatal(err)
	}
	assertStoredWorkerGuard(t, f, runnerRow, nil)
	assertWorkerGuardDecision(t, f, guard, FixedWorkerClaimAborted)
	if err := peerRunners.MarkRunnerOfflineForSession(coordinatorRunner, f.hash, now.Add(time.Second)); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("old rotated Runner session reached control writes: %v", err)
	}
	next := prepareWorkerGuardOperation(t, f, held, 2)
	if _, err := first.AcquireRunner(f.ctx, next, run, owner); err != nil {
		t.Fatal(err)
	}
	if err := first.ReleaseRunner(f.ctx, guard, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	assertStoredWorkerGuard(t, f, runnerRow, &next)
	observedAt := now.Add(2 * time.Second)
	if err := peerRunners.RunnerHeartbeatForSession(coordinatorRunner, runner.SessionTokenHash, terminal, "0.14.0", false, observedAt, extended); err != nil {
		t.Fatal(err)
	}
	assertStoredWorkerGuard(t, f, runnerRow, nil)
	assertWorkerGuardDecision(t, f, next, FixedWorkerClaimAborted)
	if _, err := peer.AcquireRunner(f.ctx, next, run, owner); !errors.Is(err, runstore.ErrRunTargetUnavailable) {
		t.Fatalf("Runner with lost native capability remained eligible: %v", err)
	}

	if err := peerRunners.RunnerHeartbeatForSession(coordinatorRunner, runner.SessionTokenHash, terminal, "0.14.0", true, observedAt.Add(time.Millisecond), extended); err != nil {
		t.Fatal(err)
	}
	last := prepareWorkerGuardOperation(t, f, held, 3)
	if _, err := first.AcquireRunner(f.ctx, last, run, owner); err != nil {
		t.Fatal(err)
	}
	if err := peerRunners.SetRunnerSharedProjects(coordinatorRunner, owner, nil); err != nil {
		t.Fatal(err)
	}
	assertStoredWorkerGuard(t, f, runnerRow, nil)
	assertWorkerGuardDecision(t, f, last, FixedWorkerClaimAborted)
	if _, err := peer.AcquireRunner(f.ctx, last, run, owner); !errors.Is(err, runstore.ErrRunTargetDenied) {
		t.Fatalf("revoked Runner share remained eligible: %v", err)
	}
}
