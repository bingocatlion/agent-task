// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoFixedDispatchCombinedReadsAndReservationPrecedence(t *testing.T) {
	var armed atomic.Bool
	var dispatchReads, boundedDispatchReads, queueReads, combinedQueueReads, cursorReads atomic.Int64
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if !armed.Load() {
			return
		}
		if cmd.CommandName == "getMore" {
			cursorReads.Add(1)
			return
		}
		if cmd.CommandName != "find" {
			return
		}
		filter, ok := cmd.Command.Lookup("filter").DocumentOK()
		if !ok {
			return
		}
		collection, _ := cmd.Command.Lookup("find").StringValueOK()
		switch collection {
		case dispatchCommands:
			dispatchReads.Add(1)
			single, _ := cmd.Command.Lookup("singleBatch").BooleanOK()
			limit, _ := cmd.Command.Lookup("limit").AsInt64OK()
			if _, ok := filter.Lookup("$or").ArrayOK(); ok && single && limit == 2 {
				boundedDispatchReads.Add(1)
			}
		case runSnapshots:
			if _, ok := filter.Lookup("$or").ArrayOK(); ok {
				queueReads.Add(1)
				combinedQueueReads.Add(1)
			} else if state, _ := filter.Lookup("admission_state").StringValueOK(); state == "queued" {
				queueReads.Add(1)
			}
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runnerID = "combined-reads-project", "combined-reads-runner"
	const owner, viewer int64 = 51, 52
	settings := FixedTargetSettings{}
	f.project(t, project, owner, domain.ProjectMember{UserID: viewer, Role: domain.ProjectRoleViewer})
	f.runner(t, runnerID, owner, 0)
	f.share(t, runnerID, owner, project)
	armed.Store(true)
	first := f.create(t, "combined-first", project, runnerID, owner, settings, "running")
	armed.Store(false)
	if dispatchReads.Load() != 1 || boundedDispatchReads.Load() != 1 || queueReads.Load() != 1 || combinedQueueReads.Load() != 1 || cursorReads.Load() != 0 {
		t.Fatalf("expected one bounded dispatch/reservation read and one queue read: dispatch=%d bounded=%d queue=%d combined=%d getMore=%d",
			dispatchReads.Load(), boundedDispatchReads.Load(), queueReads.Load(), combinedQueueReads.Load(), cursorReads.Load())
	}
	second := f.create(t, "combined-second", project, runnerID, owner, settings, "running")

	// The query matches both the original key and a different dispatch's
	// run-ID reservation. The caller's original key remains authoritative.
	exact := fixtureDispatch(project, first.ID)
	replay := fixedTargetRun(second.ID, project, runnerID, owner)
	if got, created, err := f.runs.CreateDispatchedRun(f.ctx, replay, exact, settings); err != nil || created || got.ID != first.ID {
		t.Fatalf("existing key did not take precedence: id=%q created=%t err=%v", got.ID, created, err)
	}
	mismatch := exact
	mismatch.Fingerprint = "different-input"
	if _, _, err := f.runs.CreateDispatchedRun(f.ctx, replay, mismatch, settings); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("run-ID reservation replaced the exact key's fingerprint check: %v", err)
	}
	for _, tc := range []struct {
		actor int64
		name  string
		want  error
	}{
		{viewer, "combined-denied-collision", runstore.ErrRunDispatchForbidden},
		{owner, "combined-authorized-collision", runstore.ErrRunIDAlreadyDispatched},
	} {
		dispatch := fixtureDispatch(project, tc.name)
		if _, created, err := f.runs.CreateDispatchedRun(f.ctx, fixedTargetRun(second.ID, project, runnerID, tc.actor), dispatch, settings); created || !errors.Is(err, tc.want) {
			t.Fatalf("collision %s: created=%t err=%v, want %v", tc.name, created, err, tc.want)
		}
		if _, err := f.runs.RunForDispatch(project, tc.name, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			t.Fatalf("rejected dispatch wrote a key: %v", err)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 2)
}

func TestMongoFixedDispatchCombinedQueueKeepsFixedAndAutoOrder(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, unrelated = "combined-auto-shared", "combined-auto-unrelated"
	const runnerID, platform = "combined-auto-private", "combined-auto-platform"
	const owner int64 = 61
	settings := FixedTargetSettings{PlatformRunnerIDs: []string{platform}, PlatformRunLimit: 1}
	store := openFixedAdmissionTestStore(t, f.runs.db, settings)
	f.project(t, project, owner)
	f.project(t, unrelated, owner)
	f.runner(t, runnerID, owner, 1)
	f.runner(t, platform, 0, 1)
	f.share(t, runnerID, owner, project)
	mustCreateMongoProjectAuto(t, f, store, unrelated, "unrelated-auto", owner)

	occupying := f.create(t, "combined-occupying", project, runnerID, owner, settings, "running")
	older := f.create(t, "01-combined-older-fixed", project, runnerID, owner, settings, "queued")
	automatic := mustCreateMongoProjectAuto(t, f, store, project, "02-combined-auto", owner)
	f.succeed(t, occupying)
	later := f.create(t, "03-combined-later-fixed", project, runnerID, owner, settings, "queued")
	f.create(t, "combined-platform", project, platform, owner, settings, "running")
	for _, want := range []domain.Run{older, automatic, later} {
		changes, err := store.PromoteExecutionQueuedRuns(f.ctx, alwaysMatchMongoProjectAuto)
		if err != nil || !slices.Equal(changes.Promoted, []string{want.ID}) {
			t.Fatalf("queue did not advance to %s: %+v err=%v", want.ID, changes, err)
		}
		run, ok := f.runs.RunProgress(want.ID)
		if !ok || run.AdmissionState != "held" || run.ExecutionContext.ExecutionRunnerID != runnerID {
			t.Fatalf("promoted run %s did not hold the original eligible Runner: found=%t status=%q", want.ID, ok, run.Status)
		}
		f.succeed(t, run)
	}
}
