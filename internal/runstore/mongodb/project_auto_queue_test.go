// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoProjectAutoQueueRetainsReceiptAndFencesFirstWorker(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, primary, secondary = "auto-project", "auto-primary", "auto-secondary"
	const owner, member = int64(41), int64(42)
	settings := FixedTargetSettings{}
	api := openFixedAdmissionTestStore(t, f.runs.db, settings)
	worker := openFixedAdmissionTestStore(t, f.runs.db, settings)
	f.project(t, project, owner, domain.ProjectMember{UserID: member, Role: domain.ProjectRoleMember})
	f.runner(t, primary, owner, 1)
	f.share(t, primary, owner, project)
	occupying := f.create(t, "auto-existing", project, primary, member, settings, "running")
	auto := mustCreateMongoProjectAuto(t, f, api, project, "auto-01", member)
	entry := fixtureDispatch(project, auto.ID)
	if run, created, err := api.CreateDispatchedRunContext(f.ctx, projectAutoFixtureRun(project, "unpersisted-retry", member), entry); err != nil || created || run.ID != auto.ID {
		t.Fatalf("same key did not return queued original: id=%q fresh=%v error=%v", run.ID, created, err)
	}
	mismatch := entry
	mismatch.Fingerprint = "different-input"
	if _, created, err := api.CreateDispatchedRunContext(f.ctx, projectAutoFixtureRun(project, "conflicting-retry", member), mismatch); err == nil || created {
		t.Fatal("conflicting fingerprint reused a queued dispatch")
	}
	if changes, err := worker.PromoteExecutionQueuedRuns(f.ctx, alwaysMatchMongoProjectAuto); err != nil || len(changes.Promoted) != 0 {
		t.Fatalf("auto queue bypassed an occupied Runner: %+v error=%v", changes, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(runstore.RunnerAdmissionBucketKey(primary), "held"), 1)
	f.succeed(t, occupying)
	// The younger fixed submission must queue even though this slot is now free.
	later := f.create(t, "auto-z-fixed", project, primary, member, settings, "queued")
	if changes, err := worker.PromoteExecutionQueuedRuns(f.ctx, alwaysMatchMongoProjectAuto); err != nil || !slices.Equal(changes.Promoted, []string{auto.ID}) {
		t.Fatalf("reopened Worker did not preserve FIFO across auto/fixed: %+v error=%v", changes, err)
	}
	admitted, _ := api.RunState(auto.ID)
	if admitted.ExecutionContext.ExecutionRunnerID != primary || !admitted.ExecutionContext.ExecutionPinned || !admitted.ConcurrencyExempt ||
		admitted.OwnerInstanceID != "" || admitted.Generation != 0 || admitted.ExecutionContext.ResponsibleUserID != member {
		t.Fatalf("incorrect admission before first worker: %+v", admitted.ExecutionContext)
	}
	premature := domain.RunnerTask{ID: "premature-auto-task", RunID: auto.ID, RunnerID: primary, Provider: "codex", Invocation: mongoRunnerInvocation(auto.ID)}
	if err := f.runners.PutRunnerTask(premature); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("Runner task queued before the worker acquired the run: %v", err)
	}
	if err := f.runners.MarkRunnerOffline(primary, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := worker.TryAcquireRunLease(auto.ID, "unavailable-worker", 1, time.Minute); !errors.Is(err, runstore.ErrRunTargetUnavailable) {
		t.Fatalf("selected Runner offline before lease was not rechecked: %v", err)
	}
	requeued, ok := api.RunState(auto.ID)
	if !ok || requeued.Status != "queued" || requeued.ExecutionContext.ExecutionRunnerID != "" || requeued.ExecutionContext.ExecutionPinned ||
		!requeued.QueueEnteredAt.Equal(auto.QueueEnteredAt) || requeued.Generation != 0 || requeued.OwnerInstanceID != "" {
		t.Fatal("requeue lost priority, kept a target or fabricated a lease")
	}
	if changes, err := worker.PromoteExecutionQueuedRuns(f.ctx, alwaysMatchMongoProjectAuto); err != nil || len(changes.Promoted) != 0 {
		t.Fatalf("offline Runner did not remain queued: %+v error=%v", changes, err)
	}
	f.runner(t, secondary, owner, 1)
	f.share(t, secondary, owner, project)
	if changes, err := worker.PromoteExecutionQueuedRuns(f.ctx, alwaysMatchMongoProjectAuto); err != nil || !slices.Equal(changes.Promoted, []string{auto.ID}) {
		t.Fatalf("another eligible Runner could not reserve requeued work: %+v error=%v", changes, err)
	}
	if err := worker.TryAcquireRunLease(auto.ID, "real-worker", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, ok := api.RunProgress(auto.ID)
	if !ok || current.ExecutionContext.ExecutionRunnerID != secondary || current.OwnerInstanceID != "real-worker" ||
		current.Generation != 1 || len(current.Events) != len(auto.Events)+6 {
		t.Fatalf("reassignment evidence did not preserve worker fence: owner=%q gen=%d events=%d", current.OwnerInstanceID, current.Generation, len(current.Events))
	}
	if err := f.runners.PutRunnerTask(premature); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("previous target queued work after reassignment: %v", err)
	}
	f.share(t, secondary, owner)
	if changes, err := worker.PromoteExecutionQueuedRuns(f.ctx, alwaysMatchMongoProjectAuto); err != nil || len(changes.Promoted) != 0 {
		t.Fatalf("active assignment moved after target grant changed: %+v error=%v", changes, err)
	}
	after, _ := api.RunState(auto.ID)
	fixed, _ := api.RunState(later.ID)
	if after.ExecutionContext.ExecutionRunnerID != secondary || after.OwnerInstanceID != current.OwnerInstanceID ||
		after.Generation != current.Generation || fixed.Status != "queued" {
		t.Fatal("leased work or the fixed-target queue changed after revocation")
	}
	if result, err := api.RunForDispatch(project, entry.DispatchKey, entry.Fingerprint); err != nil || result.ID != auto.ID || result.ExecutionContext.ExecutionRunnerID != secondary {
		t.Fatalf("dispatch receipt no longer follows its stable run: id=%q error=%v", result.ID, err)
	}
}

func TestMongoProjectAutoConcurrentWorkersReserveOncePerTarget(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, first, second = "auto-race-project", "auto-race-a", "auto-race-b"
	const owner, member = int64(61), int64(62)
	api := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	workers := []*FixedTargetLifecycle{openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{}), openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})}
	f.project(t, project, owner, domain.ProjectMember{UserID: member, Role: domain.ProjectRoleMember})
	for _, target := range []string{first, second} {
		f.runner(t, target, owner, 1)
		f.share(t, target, owner, project)
	}
	firstRun := mustCreateMongoProjectAuto(t, f, api, project, "auto-01", owner)
	secondRun := mustCreateMongoProjectAuto(t, f, api, project, "auto-02", owner)
	thirdRun := mustCreateMongoProjectAuto(t, f, api, project, "auto-03", owner)
	type promotion struct {
		changed runstore.FixedQueueChanges
		err     error
	}
	start := make(chan struct{})
	outcomes := make(chan promotion, len(workers))
	var waiting sync.WaitGroup
	for _, worker := range workers {
		waiting.Go(func() {
			<-start
			changed, err := worker.PromoteExecutionQueuedRuns(f.ctx, alwaysMatchMongoProjectAuto)
			outcomes <- promotion{changed, err}
		})
	}
	close(start)
	waiting.Wait()
	close(outcomes)
	var promoted []string
	for out := range outcomes {
		if out.err != nil {
			t.Fatal(out.err)
		}
		promoted = append(promoted, out.changed.Promoted...)
	}
	slices.Sort(promoted)
	if !slices.Equal(promoted, []string{firstRun.ID, secondRun.ID}) {
		t.Fatalf("duplicate reservation or FIFO loss across two workers: %v", promoted)
	}
	for _, target := range []string{first, second} {
		requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(runstore.RunnerAdmissionBucketKey(target), "held"), 1)
	}
	if current, _ := api.RunState(thirdRun.ID); current.Status != "queued" || current.ExecutionContext.ExecutionRunnerID != "" {
		t.Fatal("unmatched work acquired a target above its current quotas")
	}
	removed := mustCreateMongoProjectAuto(t, f, api, project, "auto-04-removed", member)
	f.projectRole(t, project, member, domain.ProjectRoleViewer)
	if cancelled, err := api.CancelQueuedRun(thirdRun.ID); err != nil || !cancelled {
		t.Fatalf("oldest unbound run could not be cancelled: %t %v", cancelled, err)
	}
	if changes, err := api.PromoteExecutionQueuedRuns(f.ctx, alwaysMatchMongoProjectAuto); err != nil || !slices.Equal(changes.Settled, []string{removed.ID}) {
		t.Fatalf("revoked head remained live without any capacity: %+v error=%v", changes, err)
	}
	f.assertRejected(t, removed)
}

func TestMongoProjectAutoQueueRequiresExplicitV16Upgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 15
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("cannot read v15 audit history: %v", err)
	}
	if _, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || audit.Version != prior || len(audit.Pending) != len(plans)-prior ||
		audit.Pending[0].Version != prior+1 || audit.Pending[0].SHA256 != plans[prior].record.SHA256 {
		t.Fatalf("runtime accepted the old execution queue catalog: %+v %v", audit, err)
	}
	if _, err := ApplyExecutionCatalog(ctx, db, false); err != nil {
		t.Fatal(err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != len(plans) || !slices.Equal(before, after[:prior]) || after[prior].SHA256 != plans[prior].record.SHA256 || after[prior].AppliedAt.IsZero() {
		t.Fatalf("v16 audit did not preserve v15 history: %v", err)
	}
	index := physicalMongoExecutionIndex(t, ctx, db.Collection(runSnapshots), "run_project_auto_fifo")
	filter, ok := index.Lookup("partialFilterExpression").DocumentOK()
	if !ok || filter.Lookup("queue_kind").Document().Lookup("$eq").StringValue() != domain.ExecutionPoolProjectAuto {
		t.Fatal("auto queue FIFO index was installed without its exact scope filter")
	}
	requireCount(t, ctx, db.Collection(runSnapshots), bson.D{}, 0)
}

func mustCreateMongoProjectAuto(t *testing.T, f mongoFixedTargetFixture, store *FixedTargetLifecycle, project, id string, user int64) domain.Run {
	t.Helper()
	run, created, err := store.CreateDispatchedRunContext(f.ctx, projectAutoFixtureRun(project, id, user), fixtureDispatch(project, id))
	if err != nil || !created || run.Status != "queued" || run.AdmissionState != "queued" || run.ExecutionContext.ExecutionRunnerID != "" ||
		run.Generation != 0 || run.OwnerInstanceID != "" || run.QueueEnteredAt.IsZero() {
		t.Fatalf("project auto not durably unbound: id=%q status=%q fresh=%t error=%v", run.ID, run.Status, created, err)
	}
	return run
}

func projectAutoFixtureRun(project, id string, user int64) domain.Run {
	run := fixtureRun(project, id)
	run.ExecutionContext = domain.TelemetryContext{ProjectID: project, ResponsibleUserID: user, ExecutionPool: domain.ExecutionPoolProjectAuto}
	return run
}

func alwaysMatchMongoProjectAuto(run domain.Run, runner domain.Runner) (runstore.AutoAssignPlan, bool) {
	return runstore.AutoAssignPlan{ExecutionContext: domain.TelemetryContext{
		ProjectID: run.ExecutionContext.ProjectID, ResponsibleUserID: run.ExecutionContext.ResponsibleUserID, ExecutionRunnerID: runner.ID,
	}}, true
}
