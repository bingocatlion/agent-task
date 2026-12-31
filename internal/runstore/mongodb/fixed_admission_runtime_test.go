// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoFixedAdmissionRechecksGrantsAndExpiryAcrossConnections(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	ctx := f.ctx
	const runnerID = "fixed-runtime-runner"
	var settings = FixedTargetSettings{PlatformRunnerIDs: []string{runnerID}, PlatformRunLimit: 1}
	first := openFixedAdmissionTestStore(t, f.runs.db, settings)
	second := openFixedAdmissionTestStore(t, f.runs.db, settings)
	bucketVersion := func() int64 {
		t.Helper()
		var state struct {
			Version int64 `bson:"version"`
		}
		if err := f.runs.db.Collection(admissionGates).FindOne(ctx, idFilter(runstore.PlatformAdmissionBucketKey)).Decode(&state); err != nil {
			t.Fatal(err)
		}
		return state.Version
	}
	f.project(t, "role-project", 11, domain.ProjectMember{UserID: 12, Role: domain.ProjectRoleMember})
	f.project(t, "valid-project", 21)
	refresh := func(until time.Time, renew bool) {
		t.Helper()
		runner := domain.Runner{ID: runnerID, Status: domain.RunnerStatusOnline,
			SessionTokenHash: "0123456789012345678901234567890123456789012345678901234567890123",
			SessionExpiresAt: &until}
		if err := f.runners.RegisterRunner(runner, renew); err != nil {
			t.Fatal(err)
		}
	}
	refresh(time.Now().Add(time.Minute), false)
	create := func(id, project string, actor int64) domain.Run {
		t.Helper()
		run, created, err := first.CreateDispatchedRunContext(ctx, fixedTargetRun(id, project, runnerID, actor), fixtureDispatch(project, id))
		if err != nil || !created {
			t.Fatalf("create %s: fresh=%t error=%v", id, created, err)
		}
		return run
	}
	occupying := create("runtime-occupying", "valid-project", 21)
	removed := create("runtime-removed-head", "role-project", 12)
	tail := create("runtime-tail", "valid-project", 21)
	if occupying.Status != "running" || removed.Status != "queued" || tail.Status != "queued" {
		t.Fatal("fixture did not fill and then back up the fixed slot")
	}
	occupying.Status = "succeeded"
	if err := first.PutRun(occupying); err != nil {
		t.Fatal(err)
	}
	if got, err := second.PromoteFixedQueuedRuns(ctx); err != nil || !slices.Equal(got.Promoted, []string{removed.ID}) {
		t.Fatalf("initial FIFO promotion: %+v error=%v", got, err)
	}
	f.projectRole(t, "role-project", 12, domain.ProjectRoleViewer)
	beforeRejection := bucketVersion()
	if err := first.TryAcquireRunLease(removed.ID, "wrong-worker", removed.Generation, time.Minute); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("grant revoked after promotion was still usable: %v", err)
	}
	if after := bucketVersion(); after != beforeRejection+1 {
		t.Fatalf("rejecting the first claim changed the bucket version by %d, want 1", after-beforeRejection)
	}
	rejected, _ := first.RunState(removed.ID)
	if rejected.Status != "failed" || rejected.AdmissionState != "unstarted" || rejected.OwnerInstanceID != "" {
		t.Fatal("revoked promoted head retained its slot or lease")
	}

	refresh(time.Now().Add(-time.Second), true)
	if got, err := second.PromoteFixedQueuedRuns(ctx); err != nil || len(got.Promoted) != 0 || len(got.Settled) != 0 {
		t.Fatalf("expired session did not leave FIFO head queued: %+v error=%v", got, err)
	}
	refresh(time.Now().Add(time.Minute), true)
	if got, err := second.PromoteFixedQueuedRuns(ctx); err != nil || !slices.Equal(got.Promoted, []string{tail.ID}) {
		t.Fatalf("new session did not reopen queue: %+v error=%v", got, err)
	}
	refresh(time.Now().Add(-time.Second), true)
	beforeRequeue := bucketVersion()
	if err := first.TryAcquireRunLease(tail.ID, "expired-worker", tail.Generation, time.Minute); !errors.Is(err, runstore.ErrRunTargetUnavailable) {
		t.Fatalf("session expired after promotion could still acquire: %v", err)
	}
	if after := bucketVersion(); after != beforeRequeue+1 {
		t.Fatalf("requeueing the first claim changed the bucket version by %d, want 1", after-beforeRequeue)
	}
	requeued, _ := second.RunState(tail.ID)
	if requeued.Status != "queued" || !requeued.QueueEnteredAt.Truncate(time.Millisecond).Equal(tail.QueueEnteredAt.Truncate(time.Millisecond)) {
		t.Fatal("session expiry moved the head to a new FIFO position")
	}
	refresh(time.Now().Add(time.Minute), true)
	later := create("runtime-z-later", "valid-project", 21)
	if later.Status != "queued" {
		t.Fatal("new dispatch overtook the previously paused FIFO head")
	}

	type outcome struct {
		change runstore.FixedQueueChanges
		err    error
	}
	outcomes := make(chan outcome, 2)
	start := make(chan struct{})
	var contestants sync.WaitGroup
	for _, store := range []*FixedTargetLifecycle{first, second} {
		contestants.Go(func() {
			<-start
			changed, err := store.PromoteFixedQueuedRuns(ctx)
			outcomes <- outcome{changed, err}
		})
	}
	close(start)
	contestants.Wait()
	close(outcomes)
	var promoted []string
	for out := range outcomes {
		if out.err != nil {
			t.Fatal(out.err)
		}
		promoted = append(promoted, out.change.Promoted...)
	}
	if !slices.Equal(promoted, []string{tail.ID}) {
		t.Fatalf("multiple Mongo connections did not promote exactly the old head: %v", promoted)
	}
	beforeClaim := bucketVersion()
	if err := first.TryAcquireRunLease(tail.ID, "winner-worker", tail.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := second.TryAcquireRunLease(tail.ID, "loser-worker", tail.Generation, time.Minute); !errors.Is(err, runstore.ErrRunLeaseHeld) {
		t.Fatalf("second worker completed same lease acquisition: %v", err)
	}
	if after := bucketVersion(); after != beforeClaim {
		t.Fatalf("claiming an already held slot changed the bucket version by %d", after-beforeClaim)
	}
}

func TestMongoFixedAdmissionReleaseChecksCurrentRunnerCleanup(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	ctx := f.ctx
	const runnerID = "fixed-release-runner"
	const project = "fixed-release-project"
	f.project(t, project, 13)
	if err := f.runners.RegisterRunner(domain.Runner{ID: runnerID, Status: domain.RunnerStatusOnline,
		SessionTokenHash: "0123456789012345678901234567890123456789012345678901234567890123"}, false); err != nil {
		t.Fatal(err)
	}
	store := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{PlatformRunnerIDs: []string{runnerID}, PlatformRunLimit: 1})
	run, created, err := store.CreateDispatchedRunContext(ctx, fixedTargetRun("release-head", project, runnerID, 13), fixtureDispatch(project, "release-head"))
	if err != nil || !created {
		t.Fatalf("create cleanup run: %v", err)
	}
	tail, _, err := store.CreateDispatchedRunContext(ctx, fixedTargetRun("release-tail", project, runnerID, 13), fixtureDispatch(project, "release-tail"))
	if err != nil || tail.Status != "queued" {
		t.Fatalf("create successor: %v", err)
	}
	unpinned := domain.RunnerTask{ID: "unpinned-execution", RunID: run.ID, Provider: "terminal"}
	if err := f.runners.PutRunnerTask(unpinned); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("known fixed run accepted an unpinned execution task: %v", err)
	}
	run.Status = "cancelled"
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	assertNotReleased := func(reason string) {
		t.Helper()
		if released, err := store.ReleaseCleanedRunAdmission(run.ID, "cleanup"); err != nil || released {
			t.Fatalf("released despite %s: released=%t error=%v", reason, released, err)
		}
	}
	assertNotReleased("no cleanup marker")
	marker := time.Now().UTC().Truncate(time.Millisecond)
	if claimed, err := f.runs.ClaimRunWorkspaceCleanup(run.ID, marker); err != nil || !claimed {
		t.Fatalf("claim real workspace cleanup: claimed=%t error=%v", claimed, err)
	}
	assertNotReleased("no remote cleanup receipt")
	late := domain.RunnerTask{ID: "late-execution", RunID: run.ID, RunnerID: runnerID, Provider: "terminal"}
	if err := f.runners.PutRunnerTask(late); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("an old scheduler queued work after the run closed: %v", err)
	}
	old := marker.Add(-time.Second)
	cleanup := domain.RunnerTask{ID: "old-cleanup", RunID: run.ID, RunnerID: runnerID, Provider: "terminal",
		Action: domain.RunnerTaskActionCleanupRun, Status: domain.RunnerTaskSuccess, CompletedAt: &old}
	if err := f.runners.PutRunnerTask(cleanup); err != nil {
		t.Fatal(err)
	}
	assertNotReleased("a previous cleanup receipt")
	now := time.Now()
	cleanup.ID, cleanup.CompletedAt = "current-cleanup", &now
	if err := f.runners.PutRunnerTask(cleanup); err != nil {
		t.Fatal(err)
	}
	preview := domain.RunnerTask{ID: "open-preview", RunID: run.ID, Provider: "terminal",
		Action: domain.RunnerTaskActionArchivePreview}
	if err := f.runners.PutRunnerTask(preview); err != nil {
		t.Fatalf("terminal preview must retain its existing path: %v", err)
	}
	assertNotReleased("outstanding Runner work")
	if _, err := f.runners.CancelRunnerTasksForRun(run.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if released, err := store.ReleaseCleanedRunAdmission(run.ID, "cleanup confirmed"); err != nil || !released {
		t.Fatalf("matching completed cleanup did not release one slot: released=%t error=%v", released, err)
	}
	assertNotReleased("already released state")
	current, _ := store.RunState(run.ID)
	if current.AdmissionState != "released" || current.Events[len(current.Events)-1].Type != "workspace.reclaimed" {
		t.Fatal("release receipt did not commit with the state")
	}
	if changed, err := store.PromoteFixedQueuedRuns(ctx); err != nil || !slices.Equal(changed.Promoted, []string{tail.ID}) {
		t.Fatalf("cleanup did not open exactly one slot: %+v error=%v", changed, err)
	}
}

func openFixedAdmissionTestStore(t *testing.T, database *mongo.Database, settings FixedTargetSettings) *FixedTargetLifecycle {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Disconnect(ctx); err != nil {
			t.Error(err)
		}
	})
	runs, err := OpenRunsRepo(t.Context(), client.Database(database.Name()))
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewFixedTargetLifecycle(runs, settings)
	if err != nil {
		t.Fatal(err)
	}
	return store
}
