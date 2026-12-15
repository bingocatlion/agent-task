// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionConcurrentDecisions(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	run := createWaitingRun(t, ctx, repo, "decisions", "review")
	if _, err := repo.RequestRunPause(run.ID); err != nil {
		t.Fatal(err)
	}
	var commits sync.WaitGroup
	start := make(chan struct{})
	winners := make(chan domain.NodeApproval, 12)
	for i := range 12 {
		candidate, ok := repo.RunState(run.ID)
		if !ok || !candidate.PauseRequested {
			t.Fatal("pre-approval pause is missing")
		}
		commits.Go(func() {
			<-start
			reviewer := fmt.Sprintf("reviewer-%d", i)
			approveRun(&candidate, "review", int64(i+10), reviewer)
			err := repo.PutRunAtRevision(candidate, candidate.Revision)
			if err == nil {
				winners <- *candidate.Nodes["review"].Approval
			} else if !errors.Is(err, runstore.ErrRunDecisionStale) {
				t.Errorf("unexpected decision outcome: %v", err)
			}
		})
	}
	close(start)
	commits.Wait()
	if n := len(winners); n != 1 {
		t.Fatalf("committed %d approvals, want 1", n)
	}
	winner := <-winners
	saved, ok := repo.RunState(run.ID)
	if !ok || saved.Status != "running" || saved.Revision != run.Revision+2 || saved.PauseRequested ||
		saved.Nodes["review"] == nil || saved.Nodes["review"].Status != "succeeded" ||
		saved.Nodes["review"].Approval == nil || *saved.Nodes["review"].Approval != winner {
		t.Fatalf("invalid committed approval for %q", run.ID)
	}
	if len(saved.Events) != len(run.Events)+1 || saved.Events[len(saved.Events)-1].Type != "gate.approved" ||
		len(saved.Artifacts) != 1 || !strings.Contains(saved.Artifacts[0].Content, winner.Login) || saved.TelemetrySequence != 1 {
		t.Fatalf("approval event, decision artifact or telemetry was lost")
	}
	counts := repo.db.Collection(runEntries)
	requireCount(t, ctx, counts, runKindFilter(run.ID, telemetryEntry), 1)
	requireCount(t, ctx, counts, runKindFilter(run.ID, artifactEntry), 1)
	progress, ok := repo.RunProgress(run.ID)
	if !ok || len(progress.Artifacts) != 1 || progress.Artifacts[0].Content != "" || progress.Artifacts[0].ID != saved.Artifacts[0].ID {
		t.Fatal("progress view did not omit artifact body")
	}
	if err := repo.PutRun(run); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("stale worker rewrote approved graph: %v", err)
	}
}

func TestMongoExecutionDecisionRollbackAndCancellation(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	run := createWaitingRun(t, ctx, repo, "rollback", "review")
	attempt, ok := repo.RunState(run.ID)
	if !ok {
		t.Fatal("missing review snapshot")
	}
	approveRun(&attempt, "review", 73, "reviewer")
	attempt.Artifacts[0].BlobID = "external-reference"
	if err := repo.PutRunAtRevision(attempt, run.Revision); err == nil {
		t.Fatal("decision with unavailable artifact committed")
	}
	saved, ok := repo.RunState(run.ID)
	if !ok || saved.Revision != run.Revision || saved.Status != "waiting" ||
		saved.Nodes["review"].Status != "waiting_approval" || len(saved.Events) != len(run.Events) || len(saved.Artifacts) != 0 {
		t.Fatal("failed decision left a partial projection")
	}
	requireCount(t, ctx, repo.db.Collection(runEntries), runKindFilter(run.ID, telemetryEntry), 0)

	cancelled, err := repo.RequestRunCancel(run.ID)
	if err != nil || !cancelled.CancelRequested || !repo.RunControlRequested(run.ID) {
		t.Fatalf("cancel was not persisted: %v", err)
	}
	if _, err := repo.RequestRunPause(run.ID); !errors.Is(err, runstore.ErrRunCancelPending) {
		t.Fatalf("pause overrode cancellation: %v", err)
	}
	attempt.Artifacts[0].BlobID = ""
	if err := repo.PutRunAtRevision(attempt, run.Revision); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("approval using an old version: %v", err)
	}
	attempt.Revision = cancelled.Revision
	if err := repo.PutRunAtRevision(attempt, cancelled.Revision); !errors.Is(err, runstore.ErrRunCancelPending) {
		t.Fatalf("approval using current version overrode cancellation: %v", err)
	}
	if err := repo.PutRun(run); err != nil {
		t.Fatalf("worker snapshot from before control update could not persist: %v", err)
	}
	final, ok := repo.RunState(run.ID)
	if !ok || !final.CancelRequested || final.PauseRequested || final.Revision != cancelled.Revision+1 ||
		final.Nodes["review"].Status != "waiting_approval" || len(final.Events) != len(run.Events) {
		t.Fatal("control flags or graph were changed by a stale decision")
	}
}

func TestMongoExecutionRunRecoveryAndSettlement(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	policy := fixturePolicy(runstore.PlatformAdmissionBucketKey, 1)
	project := "recovery"
	active := fixtureRun(project, "active")
	active.LeaseUntil = time.Now().Add(-time.Minute)
	entry := fixtureDispatch(project, active.ID)
	active, _, err := repo.createDispatchedRunWithPolicy(ctx, active, entry, policy)
	if err != nil {
		t.Fatal(err)
	}
	queued, _, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(project, "queued"), fixtureDispatch(project, "queued"), policy)
	if err != nil || queued.Status != "queued" {
		t.Fatalf("seed queued run: %s %v", queued.Status, err)
	}
	recovery, err := repo.RunsForRecovery()
	if err != nil || len(recovery) != 1 || recovery[0].ID != active.ID || recovery[0].Nodes != nil || recovery[0].Events != nil {
		t.Fatalf("recovery did not return exactly one live header: %d %v", len(recovery), err)
	}
	status, found, err := repo.ReadRunStatus(ctx, active.ID)
	if err != nil || !found || status != "running" {
		t.Fatalf("read status: %s %v %v", status, found, err)
	}
	stale := active
	stale.Status = "succeeded"
	if err := repo.PutRun(stale); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("expired worker settled run without a new lease: %v", err)
	}
	if err := repo.TryAcquireRunLease(active.ID, "replacement", active.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := repo.PutRunAtRevision(stale, stale.Revision); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("replacement's generation did not fence decision: %v", err)
	}
	active, _ = repo.RunState(active.ID)
	active.Status = "succeeded"
	if err := repo.PutRun(active); err != nil {
		t.Fatal(err)
	}
	stored, _ := repo.RunState(active.ID)
	if stored.AdmissionState != "released" {
		t.Fatalf("success retained admission: %s", stored.AdmissionState)
	}
	stored.Status = "running"
	if err := repo.PutRun(stored); !errors.Is(err, runstore.ErrRunDispatchClosed) {
		t.Fatalf("terminal dispatch could restart in place: %v", err)
	}
	if changed, err := repo.CancelQueuedRun(queued.ID); err != nil || !changed {
		t.Fatalf("cancel queued run: %v %v", changed, err)
	}
	settled, ok := repo.RunState(queued.ID)
	if !ok || settled.Status != "cancelled" || settled.AdmissionState != "unstarted" || settled.Revision != queued.Revision+1 {
		t.Fatal("queued cancel failed to settle atomically")
	}
	if pending, err := repo.RunsForRecovery(); err != nil || len(pending) != 0 {
		t.Fatalf("settled runs were returned for recovery: %d %v", len(pending), err)
	}
	if err := repo.DeleteRun(active.ID); err != nil {
		t.Fatal(err)
	}
	requireCount(t, ctx, repo.db.Collection(runEntries), bson.D{{Key: "run_id", Value: active.ID}}, 0)
	if _, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(project, "former"), entry, policy); created || !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("deleted run key was reopened: %v %v", created, err)
	}
}

func TestMongoExecutionDecisionSurvivesPrimaryChange(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_FAILOVER") != "1" {
		t.Skip("enable only for an isolated multi-member replica set")
	}
	if strings.Count(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI"), ",") < 2 {
		t.Fatal("failover fixture requires at least three loopback seeds")
	}
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	ctx, repo := testRepo(t, &event.CommandMonitor{
		Started: func(ctx context.Context, event *event.CommandStartedEvent) {
			collection, _ := event.Command.Lookup("insert").StringValueOK()
			if event.CommandName == "insert" && collection == runEntries && armed.CompareAndSwap(true, false) {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		},
	})
	var resume sync.Once
	defer resume.Do(func() { close(release) })
	run := createWaitingRun(t, ctx, repo, "decision-election", "review")
	// Wait at the event insert after the old primary has accepted an
	// uncommitted node update, but before the approval transaction commits.
	admin := repo.db.Client().Database("admin")
	before := waitForPrimary(t, ctx, admin, "")
	approveRun(&run, "review", 23, "failover-reviewer")
	armed.Store(true)
	done := make(chan error, 1)
	go func() { done <- repo.PutRunAtRevision(run, run.Revision) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("approval returned before stepdown: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stepDown := bson.D{{Key: "replSetStepDown", Value: 25}, {Key: "secondaryCatchUpPeriodSecs", Value: 5}}
	if err := admin.RunCommand(ctx, stepDown).Err(); err != nil && !mongo.IsNetworkError(err) {
		t.Fatal("step down fixture primary:", err)
	}
	after := waitForPrimary(t, ctx, admin, before)
	original, ok := repo.RunState(run.ID)
	if !ok || original.Revision != run.Revision || original.Nodes["review"].Status != "waiting_approval" || len(original.Artifacts) != 0 {
		t.Fatal("new primary exposed a partial node approval")
	}
	resume.Do(func() { close(release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	saved, ok := repo.RunState(run.ID)
	if !ok || saved.Revision != run.Revision+1 || saved.Nodes["review"].Approval == nil ||
		saved.Nodes["review"].Approval.Login != "failover-reviewer" || len(saved.Artifacts) != 1 ||
		len(saved.Events) != len(run.Events) || saved.TelemetrySequence != 1 {
		t.Fatal("replayed decision did not commit together on the new primary")
	}
	requireCount(t, ctx, repo.db.Collection(runEntries), runKindFilter(run.ID, telemetryEntry), 1)
	requireCount(t, ctx, repo.db.Collection(runEntries), runKindFilter(run.ID, artifactEntry), 1)
	t.Logf("decision committed once after primary changed %s -> %s", before, after)
}

func TestMongoExecutionV1UpgradePreservesRun(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	migrations, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if err := installMigrations(ctx, db, migrations[:1]); err != nil {
		t.Fatal(err)
	}
	old, err := auditMigrations(ctx, db, migrations[:1])
	if err != nil {
		t.Fatal(err)
	}
	legacy := &RunsRepo{db: db}
	dispatch := fixtureDispatch("existing", "from-v1")
	created, _, err := legacy.createDispatchedRunWithPolicy(ctx, fixtureRun(dispatch.ProjectID, "from-v1"), dispatch, fixturePolicy("platform", 0))
	if err != nil {
		t.Fatal(err)
	}
	unsetNew := bson.D{{Key: "$unset", Value: bson.D{{Key: "write_revision", Value: 1}, {Key: "control", Value: 1}}}}
	if _, err := db.Collection(runSnapshots).UpdateOne(ctx, idFilter(created.ID), unsetNew); err != nil {
		t.Fatal(err)
	}
	unsetEventKey := bson.D{{Key: "$unset", Value: bson.D{{Key: "key", Value: 1}}}}
	if _, err := db.Collection(runEntries).UpdateMany(ctx, runKindFilter(created.ID, eventEntry), unsetEventKey); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRunsRepo(ctx, db); err == nil || !strings.Contains(err.Error(), "version 2 is pending") {
		t.Fatalf("open allowed a version 1 schema: %v", err)
	}
	if err := installMigrations(ctx, db, migrations[:2]); err != nil {
		t.Fatal(err)
	}
	previous, err := readHistory(ctx, db, migrations[:2])
	if err != nil || len(previous) != 2 || previous[0] != old {
		t.Fatalf("migration changed v1 history: %v %v", previous, err)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	history, err := readHistory(ctx, db, migrations)
	if err != nil || len(history) != schemaVersion || history[0] != old || history[1] != previous[1] {
		t.Fatalf("migration changed v1 or v2 history: %v %v", history, err)
	}
	repo, err := OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	read, err := repo.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, "")
	if err != nil || !sameRun(created, read) {
		t.Fatalf("upgrade did not preserve original execution: %v", err)
	}
	if _, err := repo.RequestRunPause(read.ID); err != nil {
		t.Fatal(err)
	}
	read.Status = "waiting"
	read.Events = append(read.Events, domain.RunEvent{RunID: read.ID, ID: "continued-after-upgrade", Type: "run.waiting"})
	if err := repo.PutRun(read); err != nil {
		t.Fatal(err)
	}
	saved, ok := repo.RunState(read.ID)
	if !ok || !saved.PauseRequested || len(saved.Events) != 3 || saved.Events[2].ID != "continued-after-upgrade" {
		t.Fatal("could not resume v1 timeline and retain controls after upgrade")
	}
}

func createWaitingRun(t *testing.T, ctx context.Context, repo *RunsRepo, id, node string) domain.Run {
	t.Helper()
	project := "project-" + id
	source := fixtureRun(project, id)
	source.Nodes[node] = &domain.NodeRun{NodeID: node, Status: "running", Attempt: 2}
	run, created, err := repo.createDispatchedRunWithPolicy(ctx, source, fixtureDispatch(project, id), fixturePolicy("platform", 0))
	if err != nil || !created {
		t.Fatalf("dispatch: %v %v", created, err)
	}
	run.Status = "waiting"
	run.Nodes[node].Status = "waiting_approval"
	if err := repo.PutRun(run); err != nil {
		t.Fatal(err)
	}
	run, exists := repo.RunState(id)
	if !exists {
		t.Fatal("missing waiting run")
	}
	return run
}

func approveRun(run *domain.Run, nodeID string, userID int64, login string) {
	node := run.Nodes[nodeID]
	node.Status = "succeeded"
	node.Approval = &domain.NodeApproval{UserID: userID, Login: login, Attempt: node.Attempt, ReworkCount: node.ReworkCount}
	run.Status, run.CancelRequested, run.PauseRequested = "running", false, false
	run.Events = append(run.Events, domain.RunEvent{ID: login, RunID: run.ID, NodeID: nodeID, Type: "gate.approved"})
	run.TelemetrySequence++
	run.Telemetry = append(run.Telemetry, domain.TelemetryEvent{
		ID: login, RunID: run.ID, NodeID: nodeID, Sequence: run.TelemetrySequence, Name: "gate.approved",
	})
	run.Artifacts = append(run.Artifacts, domain.Artifact{
		ID: run.ID + "-approval", RunID: run.ID, NodeID: nodeID, Attempt: node.Attempt,
		Name: "decision", Path: "decision.md", MediaType: "text/markdown", Content: "Approved by " + login,
	})
}
