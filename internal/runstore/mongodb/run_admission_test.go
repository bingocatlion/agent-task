// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"sync"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoExecutionPromotesOldestQueuedDispatchOnce(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	project, bucket := "p-fifo", runstore.PlatformAdmissionBucketKey
	policy := fixturePolicy(bucket, 1)
	create := func(id, status string) domain.Run {
		t.Helper()
		created, fresh, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(project, id), fixtureDispatch(project, id), policy)
		if err != nil || !fresh || created.Status != status {
			t.Fatalf("create %s, expected %s: %q %v %v", id, status, created.Status, fresh, err)
		}
		return created
	}
	first := create("already-running", "running")
	legacy := create("a-original-queue-head", "queued")
	second := create("z-next-in-queue", "queued")
	// Emulate a queued run from version 1, which stored its timestamp
	// only inside the payload.
	unset := bson.D{{Key: "$unset", Value: bson.D{{Key: "queue_entered_at", Value: 1}}}}
	if _, err := repo.db.Collection(runSnapshots).UpdateOne(ctx, idFilter(legacy.ID), unset); err != nil {
		t.Fatal(err)
	}
	resolve := func(ctx context.Context, _ domain.Run) (dispatchAdmission, error) { return policy(ctx) }
	if id, err := repo.promoteQueuedRunWithPolicy(ctx, bucket, resolve); err != nil || id != "" {
		t.Fatalf("promotion exceeded held quota: %s %v", id, err)
	}
	first.Status = "succeeded"
	if err := repo.PutRun(first); err != nil {
		t.Fatal(err)
	}

	var attempts sync.WaitGroup
	winners := make(chan string, 8)
	start := make(chan struct{})
	for range 8 {
		attempts.Go(func() {
			<-start
			id, err := repo.promoteQueuedRunWithPolicy(ctx, bucket, resolve)
			if err != nil {
				t.Error(err)
			} else if id != "" {
				winners <- id
			}
		})
	}
	close(start)
	attempts.Wait()
	close(winners)
	if len(winners) != 1 || <-winners != legacy.ID {
		t.Fatal("concurrent promotions did not claim exactly the legacy queue head")
	}
	promoted, ok := repo.RunState(legacy.ID)
	if !ok || promoted.Status != "running" || promoted.AdmissionState != "held" ||
		promoted.Revision != legacy.Revision+1 || promoted.OwnerInstanceID != "" ||
		len(promoted.Events) != len(legacy.Events)+1 || promoted.Events[len(promoted.Events)-1].Type != "run.started" {
		t.Fatal("promoted run state, lease or timeline is inconsistent")
	}
	requireCount(t, ctx, repo.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 1)
	requireCount(t, ctx, repo.db.Collection(runSnapshots), admissionFilter(bucket, "queued"), 1)
	promoted.Status = "succeeded"
	if err := repo.PutRun(promoted); err != nil {
		t.Fatal(err)
	}
	if id, err := repo.promoteQueuedRunWithPolicy(ctx, bucket, resolve); err != nil || id != second.ID {
		t.Fatalf("second queue head was not promoted: %q %v", id, err)
	}
}

func TestMongoExecutionQueuePromotionRacesCancellation(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	bucket := runstore.PlatformAdmissionBucketKey
	for _, project := range []string{"race-a", "race-b", "race-c", "race-d"} {
		// Isolate this race in a different fixed runner quota bucket.
		runnerID := "runner-" + project
		bucket = runstore.RunnerAdmissionBucketKey(runnerID)
		policy := fixturePolicy(bucket, 1)
		create := func(id string) domain.Run {
			t.Helper()
			run := fixtureRun(project, id)
			run.ExecutionContext.ExecutionRunnerID = runnerID
			run, _, err := repo.createDispatchedRunWithPolicy(ctx, run, fixtureDispatch(project, id), policy)
			if err != nil {
				t.Fatal(err)
			}
			return run
		}
		running := create(project + "-running")
		head := create(project + "-head")
		tail := create(project + "-tail")
		running.Status = "succeeded"
		if err := repo.PutRun(running); err != nil {
			t.Fatal(err)
		}

		var id string
		var cancel bool
		var promotionErr, cancellationErr error
		start := make(chan struct{})
		var competitors sync.WaitGroup
		competitors.Go(func() {
			<-start
			id, promotionErr = repo.promoteQueuedRunWithPolicy(ctx, bucket, func(ctx context.Context, _ domain.Run) (dispatchAdmission, error) {
				return policy(ctx)
			})
		})
		competitors.Go(func() {
			<-start
			cancel, cancellationErr = repo.CancelQueuedRun(head.ID)
		})
		close(start)
		competitors.Wait()
		if promotionErr != nil || cancellationErr != nil {
			t.Fatalf("promotion/cancellation: %v %v", promotionErr, cancellationErr)
		}
		want := head.ID
		if cancel {
			want = tail.ID
		}
		if id != want {
			t.Fatalf("promoted %q, want %q after cancellation=%v", id, want, cancel)
		}
		requireCount(t, ctx, repo.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 1)
	}
}
