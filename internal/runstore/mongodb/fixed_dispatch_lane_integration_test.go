// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoFixedDispatchLanePreservesCrossClientReplay(t *testing.T) {
	var armed atomic.Bool
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		if cmd.CommandName != "update" || cmd.Command.Lookup("update").StringValue() != admissionGates || !armed.CompareAndSwap(true, false) {
			return
		}
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runnerID = "dispatch-lane-project", "dispatch-lane-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runnerID, owner, 1)
	f.share(t, runnerID, owner, project)
	settings := FixedTargetSettings{}
	peer := openFixedAdmissionTestStore(t, f.runs.db, settings)
	bucket := runstore.RunnerAdmissionBucketKey(runnerID)

	type response struct {
		run     domain.Run
		created bool
		err     error
	}
	later := func(ctx context.Context, id string, dispatch runstore.Dispatch) <-chan response {
		out := make(chan response, 1)
		go func() {
			run, created, err := f.runs.CreateDispatchedRun(ctx, fixedTargetRun(id, project, runnerID, owner), dispatch, settings)
			out <- response{run, created, err}
		}()
		return out
	}
	shared := fixtureDispatch(project, "shared-lane-key")
	queued := fixtureDispatch(project, "local-queued-key")
	never := fixtureDispatch(project, "cancelled-lane-key")
	armed.Store(true)
	first := later(f.ctx, "local-original-candidate", shared)
	select {
	case <-entered:
	case result := <-first:
		t.Fatalf("local dispatch did not reach the bucket write: %+v", result)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	second := later(f.ctx, "local-queued-candidate", queued)
	waitForFixedDispatchWaiters(t, &f.runs.fixedDispatchLanes, bucket, 1)
	cancelCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	obsolete := later(cancelCtx, "cancelled-lane-candidate", never)
	waitForFixedDispatchWaiters(t, &f.runs.fixedDispatchLanes, bucket, 2)
	cancel()
	if result := waitForFixedDispatchResult(t, obsolete); !errors.Is(result.err, context.Canceled) || result.created {
		t.Fatalf("a cancelled lane waiter started a write: %+v", result)
	}

	// An independent repo has no access to the first process's lane. It can
	// commit the same exact key while the first transaction has an old snapshot.
	original, created, err := peer.CreateDispatchedRunContext(f.ctx, fixedTargetRun("peer-original", project, runnerID, owner), shared)
	if err != nil || !created || original.ID != "peer-original" || original.AdmissionState != "held" {
		t.Fatalf("peer did not commit the original run: id=%q created=%t err=%v", original.ID, created, err)
	}
	release()
	if result := waitForFixedDispatchResult(t, first); result.err != nil || result.created || result.run.ID != original.ID {
		t.Fatalf("local dispatch did not replay the remote original: id=%q created=%t err=%v", result.run.ID, result.created, result.err)
	}
	if result := waitForFixedDispatchResult(t, second); result.err != nil || !result.created || result.run.ID != "local-queued-candidate" || result.run.AdmissionState != "queued" {
		t.Fatalf("next local dispatch did not respect the remote Runner slot: id=%q created=%t err=%v", result.run.ID, result.created, result.err)
	}
	wrongFingerprint := shared
	wrongFingerprint.Fingerprint += "-changed"
	if _, _, err := f.runs.CreateDispatchedRun(f.ctx, fixedTargetRun("different-input", project, runnerID, owner), wrongFingerprint, settings); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("a different fingerprint inherited the original result: %v", err)
	}
	if _, err := peer.RunForDispatch(project, never.DispatchKey, never.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("cancelled dispatch left a durable key: %v", err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 2)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "queued"), 1)
}
