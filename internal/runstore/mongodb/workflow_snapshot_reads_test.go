// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"agentflow/internal/domain"
)

type workflowSnapshotResult struct {
	workflow domain.WorkflowDefinition
	err      error
}

func startWorkflowSnapshotRead(ctx context.Context, reads *workflowSnapshotReads, id string, read func(context.Context, string) (workflowDoc, error)) <-chan workflowSnapshotResult {
	result := make(chan workflowSnapshotResult, 1)
	go func() {
		wf, err := reads.definition(ctx, id, read)
		result <- workflowSnapshotResult{wf, err}
	}()
	return result
}

func workflowSnapshotDoc(t *testing.T, id string, revision int) workflowDoc {
	t.Helper()
	wf := domain.WorkflowDefinition{ID: id, Revision: revision, Nodes: []domain.WorkflowNode{
		{ID: "script", Type: "script", ClaimedFiles: []string{"original"}},
	}}
	payload, err := json.Marshal(wf)
	if err != nil {
		t.Fatal(err)
	}
	return workflowDoc{ID: workflowKey{ID: id}, Revision: revision, Payload: payload}
}

func TestMongoFixedDispatchWorkflowSnapshotCohortOverlappingReadsAreIsolated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads workflowSnapshotReads
		base := workflowSnapshotDoc(t, "workflow", 1)
		var readCount atomic.Int32
		read := func(context.Context, string) (workflowDoc, error) {
			readCount.Add(1)
			return base, nil
		}
		first := startWorkflowSnapshotRead(t.Context(), &reads, "workflow", read)
		synctest.Wait()
		second := startWorkflowSnapshotRead(t.Context(), &reads, "workflow", read)
		synctest.Wait()
		one, two := <-first, <-second
		if one.err != nil || two.err != nil || readCount.Load() != 1 {
			t.Fatalf("expected one shared successful read, got %d reads and errors %v, %v", readCount.Load(), one.err, two.err)
		}
		one.workflow.Nodes[0].ClaimedFiles[0] = "changed"
		if two.workflow.Nodes[0].ClaimedFiles[0] != "original" {
			t.Fatal("callers shared nested workflow data")
		}
	})
}

func TestMongoFixedDispatchWorkflowSnapshotCohortClosesAtCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads workflowSnapshotReads
		base := workflowSnapshotDoc(t, "workflow", 1)
		var readCount atomic.Int32
		read := func(context.Context, string) (workflowDoc, error) {
			readCount.Add(1)
			return base, nil
		}
		results := make([]<-chan workflowSnapshotResult, workflowSnapshotMaxWaiters+1)
		for i := range results {
			results[i] = startWorkflowSnapshotRead(t.Context(), &reads, "workflow", read)
		}
		synctest.Wait()
		if got := readCount.Load(); got != 1 {
			t.Fatalf("a full batch should start before the timer, got %d reads", got)
		}
		for _, result := range results {
			if got := <-result; got.err != nil {
				t.Fatal(got.err)
			}
		}
		if got := readCount.Load(); got != 2 {
			t.Fatalf("one more waiter should start another batch, got %d reads", got)
		}
	})
}

func TestMongoFixedDispatchWorkflowSnapshotCohortLateReadSeesNewRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads workflowSnapshotReads
		current := workflowSnapshotDoc(t, "workflow", 1)
		started := make(chan int, 3)
		releaseFirst := make(chan struct{}, 1)
		defer close(releaseFirst)
		read := func(ctx context.Context, _ string) (workflowDoc, error) {
			snapshot := current
			started <- snapshot.Revision
			if snapshot.Revision == 1 {
				select {
				case <-releaseFirst:
				case <-ctx.Done():
					return workflowDoc{}, ctx.Err()
				}
			}
			return snapshot, nil
		}
		first := startWorkflowSnapshotRead(t.Context(), &reads, "workflow", read)
		if revision := <-started; revision != 1 {
			t.Fatalf("first snapshot revision = %d, want 1", revision)
		}
		current = workflowSnapshotDoc(t, "workflow", 2)
		late := startWorkflowSnapshotRead(t.Context(), &reads, "workflow", read)
		synctest.Wait()
		time.Sleep(workflowSnapshotGatherWindow)
		synctest.Wait()
		select {
		case revision := <-started:
			if revision != 2 {
				t.Fatalf("late snapshot revision = %d, want 2", revision)
			}
		default:
			t.Fatal("late caller did not start an independent snapshot")
		}
		releaseFirst <- struct{}{}
		if got := <-first; got.err != nil || got.workflow.Revision != 1 {
			t.Fatalf("first revision = %d, err = %v", got.workflow.Revision, got.err)
		}
		if got := <-late; got.err != nil || got.workflow.Revision != 2 {
			t.Fatalf("late revision = %d, err = %v", got.workflow.Revision, got.err)
		}
		current = workflowSnapshotDoc(t, "workflow", 3)
		if result, err := reads.definition(t.Context(), "workflow", read); err != nil || result.Revision != 3 {
			t.Fatalf("completed cohort retained revision %d, err = %v", result.Revision, err)
		}
	})
}

func TestMongoFixedDispatchWorkflowSnapshotCohortCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads workflowSnapshotReads
		started := make(chan context.Context, 1)
		read := func(ctx context.Context, _ string) (workflowDoc, error) {
			started <- ctx
			<-ctx.Done()
			return workflowDoc{}, ctx.Err()
		}
		firstCtx, stopFirst := context.WithCancel(t.Context())
		defer stopFirst()
		secondCtx, stopSecond := context.WithCancel(t.Context())
		defer stopSecond()
		first := startWorkflowSnapshotRead(firstCtx, &reads, "workflow", read)
		synctest.Wait()
		second := startWorkflowSnapshotRead(secondCtx, &reads, "workflow", read)
		synctest.Wait()
		database := <-started
		stopFirst()
		if result := <-first; !errors.Is(result.err, context.Canceled) || database.Err() != nil {
			t.Fatalf("first cancellation returned %v, shared read error %v", result.err, database.Err())
		}
		stopSecond()
		if result := <-second; !errors.Is(result.err, context.Canceled) {
			t.Fatalf("second cancellation returned %v", result.err)
		}
		<-database.Done()
		synctest.Wait()
		if reads.active != 0 || len(reads.pending) != 0 || len(started) != 0 {
			t.Fatal("all-cancelled callers left active, pending or additional reads")
		}

		beforeRead, stopBeforeRead := context.WithCancel(t.Context())
		cancelled := startWorkflowSnapshotRead(beforeRead, &reads, "workflow", read)
		synctest.Wait()
		stopBeforeRead()
		if result := <-cancelled; !errors.Is(result.err, context.Canceled) {
			t.Fatalf("pre-read cancellation returned %v", result.err)
		}
		synctest.Wait()
		if reads.active != 0 || len(reads.pending) != 0 || len(started) != 0 {
			t.Fatal("pre-read cancellation left pending state or opened a snapshot")
		}
	})
}

func TestMongoFixedDispatchWorkflowSnapshotCohortRawKeysAndErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads workflowSnapshotReads
		base := workflowSnapshotDoc(t, "workflow", 1)
		deleted := base
		deleted.ID.Generic, deleted.Deleted = true, true
		_, wantDeleted := deleted.definition()
		readErr := errors.New("lookup failed")
		read := func(_ context.Context, id string) (workflowDoc, error) {
			switch id {
			case "workflow":
				return base, nil
			case " workflow ":
				return deleted, nil
			default:
				return workflowDoc{}, readErr
			}
		}
		ordinary := startWorkflowSnapshotRead(t.Context(), &reads, "workflow", read)
		synctest.Wait()
		tombstone := startWorkflowSnapshotRead(t.Context(), &reads, " workflow ", read)
		failed := startWorkflowSnapshotRead(t.Context(), &reads, "failed", read)
		if got := <-ordinary; got.err != nil || got.workflow.ID != "workflow" {
			t.Fatalf("ordinary lookup returned ID %q, error %v", got.workflow.ID, got.err)
		}
		if got := <-tombstone; got.err == nil || !errors.Is(got.err, wantDeleted) {
			t.Fatalf("generic tombstone returned error %v, want %v", got.err, wantDeleted)
		}
		if got := <-failed; !errors.Is(got.err, readErr) {
			t.Fatalf("lookup returned error %v, want %v", got.err, readErr)
		}
	})
}
