// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoFixedFirstClaimOneWrite(t *testing.T) {
	for _, tc := range []struct {
		name               string
		generation         int
		withExpiry, legacy bool
	}{
		{name: "live_session", withExpiry: true},
		{name: "generation_one_without_expiry", generation: 1},
		{name: "legacy_projection", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var recording atomic.Bool
			var mu sync.Mutex
			var writes []string
			monitor := &event.CommandMonitor{Started: func(_ context.Context, command *event.CommandStartedEvent) {
				if !recording.Load() || command.CommandName != "findAndModify" && command.CommandName != "update" {
					return
				}
				collection, _ := command.Command.Lookup(command.CommandName).StringValueOK()
				mu.Lock()
				writes = append(writes, command.CommandName+" "+collection)
				mu.Unlock()
			}}
			var expires *time.Time
			if tc.withExpiry {
				at := time.Now().Truncate(time.Millisecond).Add(time.Minute + time.Nanosecond)
				expires = &at
			}
			f, store, run := newMongoFirstClaimRun(t, monitor, expires)
			snapshots := f.runs.db.Collection(runSnapshots)
			if tc.legacy {
				update := bson.D{{Key: "$unset", Value: bson.D{{Key: "control", Value: ""}}}}
				if _, err := snapshots.UpdateOne(f.ctx, idFilter(run.ID), update); err != nil {
					t.Fatal(err)
				}
			}
			const owner = "$first-worker"
			const ttl = time.Minute + 500*time.Microsecond
			recording.Store(true)
			err := store.TryAcquireRunLease(run.ID, owner, tc.generation, ttl)
			recording.Store(false)
			if err != nil {
				t.Fatal(err)
			}
			wantWrites := []string{"findAndModify " + projectEntries, "findAndModify " + runnerRegistryEntries}
			if tc.legacy {
				// Without the control projection, the conditional update
				// misses and the existing lock and lease writes take over.
				wantWrites = append(wantWrites, "update "+runSnapshots, "findAndModify "+runSnapshots)
			}
			wantWrites = append(wantWrites, "update "+runSnapshots)
			mu.Lock()
			gotWrites := slices.Clone(writes)
			mu.Unlock()
			if !slices.Equal(gotWrites, wantWrites) {
				t.Fatalf("writes during first claim: got %v, want %v", gotWrites, wantWrites)
			}
			var stored struct {
				Snapshot     runSnapshot   `bson:",inline"`
				LeaseCommand bson.ObjectID `bson:"lease_command"`
			}
			if err := snapshots.FindOne(f.ctx, idFilter(run.ID)).Decode(&stored); err != nil {
				t.Fatal(err)
			}
			state := stored.Snapshot.LeaseState
			if state.Lease.Owner != owner || state.Lease.Generation != 1 || stored.Snapshot.FixedFirstClaim ||
				state.Status != "running" || stored.Snapshot.AdmissionState != "held" {
				t.Fatalf("unexpected state after first claim: lease=%+v first=%v status=%q admission=%q",
					state.Lease, stored.Snapshot.FixedFirstClaim, state.Status, stored.Snapshot.AdmissionState)
			}
			if stored.LeaseCommand.IsZero() || state.LeaseReadAt.IsZero() ||
				!state.Lease.Until.Equal(state.LeaseReadAt.Add(ttl.Truncate(time.Millisecond))) {
				t.Fatalf("lease markers and expiry were not written using the server clock: %v %+v", stored.LeaseCommand, state)
			}
		})
	}

	t.Run("session_expires_after_fence", func(t *testing.T) {
		var armed atomic.Bool
		var bucketWrites atomic.Int32
		atConditionalUpdate, proceed := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(proceed) })
		defer release()
		monitor := &event.CommandMonitor{Started: func(ctx context.Context, command *event.CommandStartedEvent) {
			if command.CommandName != "update" {
				return
			}
			collection, _ := command.Command.Lookup("update").StringValueOK()
			if collection == admissionGates {
				bucketWrites.Add(1)
			}
			if collection != runSnapshots || !armed.CompareAndSwap(true, false) {
				return
			}
			close(atConditionalUpdate)
			select {
			case <-proceed:
			case <-ctx.Done():
			}
		}}
		f, store, run := newMongoFirstClaimRun(t, monitor, nil)
		readClock := func() time.Time {
			t.Helper()
			var now struct {
				Clock time.Time `bson:"clock"`
			}
			projection := bson.D{{Key: "_id", Value: 0}, {Key: "clock", Value: "$$NOW"}}
			err := f.runs.db.Collection(runSnapshots).FindOne(f.ctx, idFilter(run.ID), options.FindOne().SetProjection(projection)).Decode(&now)
			if err != nil || now.Clock.IsZero() {
				t.Fatalf("read MongoDB clock: %v (%v)", now.Clock, err)
			}
			return now.Clock
		}
		expires := readClock().Add(2 * time.Second)
		registry := f.runs.db.Collection(runnerRegistryEntries)
		if _, err := registry.UpdateOne(f.ctx, idFilter(run.ExecutionContext.ExecutionRunnerID),
			setFields(bson.D{{Key: "session_expires_at_ns", Value: expires.UnixNano()}})); err != nil {
			t.Fatal(err)
		}
		bucketWrites.Store(0)
		armed.Store(true)
		result := make(chan error, 1)
		go func() { result <- store.TryAcquireRunLease(run.ID, "worker", 0, time.Minute) }()
		waitForFixedDispatchResult(t, atConditionalUpdate)
		deadline := time.Now().Add(5 * time.Second)
		for readClock().Before(expires) {
			if time.Now().After(deadline) {
				t.Fatal("MongoDB clock never reached the Runner session expiry")
			}
			time.Sleep(10 * time.Millisecond)
		}
		release()
		if err := waitForFixedDispatchResult(t, result); !errors.Is(err, runstore.ErrRunTargetUnavailable) {
			t.Fatalf("session expired after its fence and still reached acquisition: %v", err)
		}
		if got := bucketWrites.Load(); got != 1 {
			t.Fatalf("bucket writes during expiry and requeue: got %d, want 1", got)
		}
		current, ok := store.RunState(run.ID)
		if !ok || current.Status != "queued" || current.AdmissionState != "queued" ||
			current.OwnerInstanceID != "" || current.Generation != 0 || !current.LeaseUntil.IsZero() ||
			!current.QueueEnteredAt.Equal(run.CreatedAt) {
			t.Fatalf("expired claim did not requeue at its original position: found=%t status=%q admission=%q owner=%q generation=%d queue time=%s",
				ok, current.Status, current.AdmissionState, current.OwnerInstanceID, current.Generation, current.QueueEnteredAt)
		}
	})
}

func newMongoFirstClaimRun(t *testing.T, monitor *event.CommandMonitor, expires *time.Time) (mongoFixedTargetFixture, *FixedTargetLifecycle, domain.Run) {
	t.Helper()
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runnerID = "first-claim-project", "first-claim-runner"
	const owner int64 = 12
	f.project(t, project, owner)
	runner := domain.Runner{ID: runnerID, Status: domain.RunnerStatusOnline,
		SessionTokenHash: "0123456789012345678901234567890123456789012345678901234567890123",
		SessionExpiresAt: expires}
	if err := f.runners.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	store, err := NewFixedTargetLifecycle(f.runs, FixedTargetSettings{
		PlatformRunnerIDs: []string{runnerID}, PlatformRunLimit: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	candidate := fixedTargetRun("first-claim-run", project, runnerID, owner)
	candidate.OwnerInstanceID, candidate.Generation, candidate.LeaseUntil = "", 0, time.Time{}
	run, created, err := store.CreateDispatchedRunContext(f.ctx, candidate, fixtureDispatch(project, candidate.ID))
	if err != nil || !created || run.Status != "running" || run.AdmissionState != "held" {
		t.Fatalf("create held run: created=%t status=%q admission=%q error=%v", created, run.Status, run.AdmissionState, err)
	}
	return f, store, run
}
