// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

func waitForFixedDispatchWaiters(t *testing.T, g *fixedDispatchLanes, bucket string, want int) {
	t.Helper()
	deadline, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		g.mu.Lock()
		lane := g.lanes[bucket]
		ready := want == 0 && lane == nil || want > 0 && lane != nil && len(lane.waiters) == want
		g.mu.Unlock()
		if ready {
			return
		}
		select {
		case <-deadline.Done():
			t.Fatalf("fixed dispatch bucket %q did not collect %d waiters", bucket, want)
		case <-ticker.C:
		}
	}
}

func waitForFixedDispatchResult[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("fixed dispatch did not finish")
		var zero T
		return zero
	}
}

func testFixedDispatchRequest(ctx context.Context, project, id, key, runner string, owner int64) *fixedDispatchRequest {
	run := fixedTargetRun(id, project, runner, owner)
	dispatch := fixtureDispatch(project, key)
	return &fixedDispatchRequest{
		ctx: ctx, run: run, dispatch: dispatch, entry: newDispatchCommand(run, dispatch),
		batchable: true, queuedAt: time.Now(), done: make(chan fixedDispatchOutcome, 1),
	}
}

func TestMongoFixedDispatchLaneFIFOAndCancellation(t *testing.T) {
	var lanes fixedDispatchLanes
	const bucket = "runner:hot"
	const project = "project"
	started := make(chan struct{})
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	defer release()
	groups := make(chan []string, 5)
	execute := func(_ string, group []*fixedDispatchRequest) {
		ids := make([]string, len(group))
		for i, request := range group {
			ids[i] = request.run.ID
		}
		if ids[0] == "first" {
			close(started)
			<-unblock
		}
		groups <- ids
		for _, request := range group {
			request.done <- fixedDispatchOutcome{}
		}
	}
	submit := func(ctx context.Context, bucket, project, id string) <-chan fixedDispatchOutcome {
		out := make(chan fixedDispatchOutcome, 1)
		go func() {
			outcome, admitted := lanes.submit(bucket, testFixedDispatchRequest(ctx, project, id, id, bucket, 1), execute)
			if !admitted {
				outcome.err = errors.New("unexpected dispatch lane overload")
			}
			out <- outcome
		}()
		return out
	}

	first := submit(t.Context(), bucket, project, "first")
	waitForFixedDispatchResult(t, started)
	older := submit(t.Context(), bucket, project, "older")
	waitForFixedDispatchWaiters(t, &lanes, bucket, 1)
	cancelCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cancelled := submit(cancelCtx, bucket, project, "cancelled")
	waitForFixedDispatchWaiters(t, &lanes, bucket, 2)
	next := submit(t.Context(), bucket, project, "next")
	waitForFixedDispatchWaiters(t, &lanes, bucket, 3)
	newest := submit(t.Context(), bucket, project, "newest")
	waitForFixedDispatchWaiters(t, &lanes, bucket, 4)
	different := submit(t.Context(), bucket, "other-project", "different-project")
	waitForFixedDispatchWaiters(t, &lanes, bucket, 5)
	// This request could join the compatible prefix if the lane skipped the
	// intervening project. It must keep its place behind that request.
	tail := submit(t.Context(), bucket, project, "tail")
	waitForFixedDispatchWaiters(t, &lanes, bucket, 6)
	if outcome := waitForFixedDispatchResult(t, submit(t.Context(), "runner:other", project, "independent")); outcome.err != nil {
		t.Fatalf("an independent bucket could not proceed: %v", outcome.err)
	}

	cancel()
	if outcome := waitForFixedDispatchResult(t, cancelled); !errors.Is(outcome.err, context.Canceled) {
		t.Fatalf("cancelled queue waiter reached execution: %v", outcome.err)
	}
	waitForFixedDispatchWaiters(t, &lanes, bucket, 5)
	release()
	for _, result := range []<-chan fixedDispatchOutcome{first, older, next, newest, different, tail} {
		if outcome := waitForFixedDispatchResult(t, result); outcome.err != nil {
			t.Fatalf("live dispatch did not reach execution: %v", outcome.err)
		}
	}
	for _, want := range [][]string{{"independent"}, {"first"}, {"older", "next", "newest"}, {"different-project"}, {"tail"}} {
		if got := waitForFixedDispatchResult(t, groups); !slices.Equal(got, want) {
			t.Fatalf("group = %v, want %v", got, want)
		}
	}
	waitForFixedDispatchWaiters(t, &lanes, bucket, 0)
}

func TestMongoFixedDispatchLaneGroupCompatibility(t *testing.T) {
	for name, change := range map[string]func(*fixedDispatchRequest, *fixedDispatchRequest){
		"project":          func(_, next *fixedDispatchRequest) { next.entry.ID.ProjectID = "other" },
		"actor":            func(_, next *fixedDispatchRequest) { next.run.ExecutionContext.ResponsibleUserID = 2 },
		"runner":           func(_, next *fixedDispatchRequest) { next.run.ExecutionContext.ExecutionRunnerID = "other" },
		"managed IDs":      func(_, next *fixedDispatchRequest) { next.settings.PlatformRunnerIDs = []string{"other"} },
		"managed limit":    func(_, next *fixedDispatchRequest) { next.settings.PlatformRunLimit = 2 },
		"duplicate key":    func(first, next *fixedDispatchRequest) { next.entry.ID = first.entry.ID },
		"duplicate run ID": func(first, next *fixedDispatchRequest) { next.entry.RunID = first.entry.RunID },
		"ineligible":       func(_, next *fixedDispatchRequest) { next.batchable = false },
	} {
		t.Run(name, func(t *testing.T) {
			first := testFixedDispatchRequest(t.Context(), "project", "first", "first", "runner", 1)
			next := testFixedDispatchRequest(t.Context(), "project", "next", "next", "runner", 1)
			last := testFixedDispatchRequest(t.Context(), "project", "last", "last", "runner", 1)
			change(first, next)
			if width := fixedDispatchGroupWidth([]*fixedDispatchRequest{first, next, last}); width != 1 {
				t.Fatalf("group skipped or included an incompatible request: width %d", width)
			}
		})
	}
}

func TestMongoFixedDispatchLaneCapsCompatibleGroup(t *testing.T) {
	var waiters []*fixedDispatchRequest
	for i := range 9 {
		id := strconv.Itoa(i)
		waiters = append(waiters, testFixedDispatchRequest(t.Context(), "project", id, id, "runner", 1))
	}
	if width := fixedDispatchGroupWidth(waiters); width != 8 {
		t.Fatalf("compatible FIFO prefix width = %d, want 8", width)
	}
}

func TestMongoFixedDispatchLaneBoundsUseDirectFallback(t *testing.T) {
	var lanes fixedDispatchLanes
	const hot = "runner:full"
	lanes.lanes = map[string]*fixedDispatchLane{hot: {waiters: make([]*fixedDispatchRequest, fixedDispatchMaxWaiters)}}
	for i := len(lanes.lanes); i < fixedDispatchMaxLanes; i++ {
		lanes.lanes[strconv.Itoa(i)] = &fixedDispatchLane{}
	}
	for _, bucket := range []string{hot, "runner:new"} {
		request := testFixedDispatchRequest(t.Context(), "project", "candidate", "key", "runner", 1)
		if _, admitted := lanes.submit(bucket, request, nil); admitted {
			t.Fatalf("overflow of %q did not select the original direct path", bucket)
		}
	}
	if len(lanes.lanes) != fixedDispatchMaxLanes || len(lanes.lanes[hot].waiters) != fixedDispatchMaxWaiters {
		t.Fatal("fallback grew an already saturated lane")
	}
}
