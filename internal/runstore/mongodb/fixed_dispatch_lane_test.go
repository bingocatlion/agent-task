// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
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
			outcome, admitted := lanes.submit(bucket, testFixedDispatchRequest(ctx, project, id, id, bucket, 1), 0, execute)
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
			if width := fixedDispatchGroupWidth([]*fixedDispatchRequest{first, next, last}, fixedDispatchBulkLimit); width != 1 {
				t.Fatalf("group skipped or included an incompatible request: width %d", width)
			}
		})
	}
}

func TestMongoFixedDispatchLaneCapsCompatibleGroup(t *testing.T) {
	var waiters []*fixedDispatchRequest
	for i := range fixedDispatchBulkLimit + 1 {
		id := strconv.Itoa(i)
		waiters = append(waiters, testFixedDispatchRequest(t.Context(), "project", id, id, "runner", 1))
	}
	bulk := &fixedDispatchBulkSupport{}
	var lanes fixedDispatchLanes
	const bucket = "runner:width"
	for _, tc := range []struct {
		name    string
		support *fixedDispatchBulkSupport
		enabled bool
		width   int
	}{
		{"unsupported", nil, false, 8},
		{"enabled", bulk, true, 24},
		{"disabled", bulk, false, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lanes.bulk = tc.support
			bulk.enabled.Store(tc.enabled)
			lane := &fixedDispatchLane{waiters: slices.Clone(waiters)}
			group := lanes.next(bucket, lane)
			if !slices.Equal(group, waiters[:tc.width]) || !slices.Equal(lane.waiters, waiters[tc.width:]) {
				t.Fatalf("got width %d, want first %d requests in FIFO order", len(group), tc.width)
			}
		})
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
		if _, admitted := lanes.submit(bucket, request, 0, nil); admitted {
			t.Fatalf("overflow of %q did not select the original direct path", bucket)
		}
	}
	if len(lanes.lanes) != fixedDispatchMaxLanes || len(lanes.lanes[hot].waiters) != fixedDispatchMaxWaiters {
		t.Fatal("fallback grew an already saturated lane")
	}
}

func TestMongoFixedDispatchLaneStartupGather(t *testing.T) {
	const bucket, project, runner = "runner:startup", "project", "startup"
	// A long test window makes a missed wake fail the test rather than race a
	// short wall-clock timeout. Only the timer case relies on natural expiry.
	const blockedWindow = time.Hour
	type execution struct {
		ids     []string
		proceed chan struct{}
	}
	setup := func(t *testing.T, window time.Duration) (*fixedDispatchLanes, <-chan execution, func(context.Context, string, string, bool) <-chan fixedDispatchOutcome) {
		t.Helper()
		lanes := &fixedDispatchLanes{}
		executions := make(chan execution, 2)
		execute := func(_ string, group []*fixedDispatchRequest) {
			batch := execution{ids: make([]string, 0, len(group)), proceed: make(chan struct{})}
			for _, request := range group {
				batch.ids = append(batch.ids, request.run.ID)
			}
			select {
			case executions <- batch:
			case <-t.Context().Done():
			}
			select {
			case <-batch.proceed:
			case <-t.Context().Done():
			}
			for _, request := range group {
				request.done <- fixedDispatchOutcome{}
			}
		}
		submit := func(ctx context.Context, project, id string, batchable bool) <-chan fixedDispatchOutcome {
			out := make(chan fixedDispatchOutcome, 1)
			request := testFixedDispatchRequest(ctx, project, id, id, runner, 1)
			request.batchable = batchable
			go func() {
				outcome, admitted := lanes.submit(bucket, request, window, execute)
				if !admitted {
					outcome.err = errors.New("unexpected dispatch lane overload")
				}
				out <- outcome
			}()
			return out
		}
		return lanes, executions, submit
	}
	expect := func(t *testing.T, batches <-chan execution, ids ...string) execution {
		t.Helper()
		batch := waitForFixedDispatchResult(t, batches)
		if !slices.Equal(batch.ids, ids) {
			t.Fatalf("group = %v, want %v", batch.ids, ids)
		}
		return batch
	}
	complete := func(t *testing.T, responses ...<-chan fixedDispatchOutcome) {
		t.Helper()
		for _, response := range responses {
			if got := waitForFixedDispatchResult(t, response); got.err != nil {
				t.Fatal(got.err)
			}
		}
	}

	t.Run("full_batch_wakes_and_backlog_does_not_wait", func(t *testing.T) {
		lanes, batches, submit := setup(t, blockedWindow)
		var firstIDs []string
		var responses []<-chan fixedDispatchOutcome
		for i := range fixedDispatchBatchLimit {
			id := strconv.Itoa(i)
			firstIDs = append(firstIDs, id)
			responses = append(responses, submit(t.Context(), project, id, true))
			if i+1 < fixedDispatchBatchLimit {
				waitForFixedDispatchWaiters(t, lanes, bucket, i+1)
			}
		}
		first := expect(t, batches, firstIDs...)
		responses = append(responses, submit(t.Context(), project, "older", true))
		waitForFixedDispatchWaiters(t, lanes, bucket, 1)
		responses = append(responses, submit(t.Context(), project, "newer", true))
		waitForFixedDispatchWaiters(t, lanes, bucket, 2)
		close(first.proceed)
		second := expect(t, batches, "older", "newer")
		close(second.proceed)
		complete(t, responses...)
		waitForFixedDispatchWaiters(t, lanes, bucket, 0)
	})

	t.Run("incompatible_request_flushes_prefix_in_fifo_order", func(t *testing.T) {
		lanes, batches, submit := setup(t, blockedWindow)
		first := submit(t.Context(), project, "first", true)
		waitForFixedDispatchWaiters(t, lanes, bucket, 1)
		second := submit(t.Context(), project, "second", true)
		waitForFixedDispatchWaiters(t, lanes, bucket, 2)
		barrier := submit(t.Context(), "other-project", "barrier", true)
		// A request arriving beyond an incompatible waiter stays in the backlog.
		prefix := expect(t, batches, "first", "second")
		tail := submit(t.Context(), project, "tail", true)
		waitForFixedDispatchWaiters(t, lanes, bucket, 2)
		close(prefix.proceed)
		close(expect(t, batches, "barrier").proceed)
		close(expect(t, batches, "tail").proceed)
		complete(t, first, second, barrier, tail)
	})

	t.Run("cancelled_head_preserves_live_fifo_prefix", func(t *testing.T) {
		lanes, batches, submit := setup(t, blockedWindow)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		head := submit(ctx, project, "cancelled-head", true)
		waitForFixedDispatchWaiters(t, lanes, bucket, 1)
		lanes.mu.Lock()
		startupUntil := lanes.lanes[bucket].startupUntil
		lanes.mu.Unlock()
		first := submit(t.Context(), project, "first", true)
		waitForFixedDispatchWaiters(t, lanes, bucket, 2)
		second := submit(t.Context(), project, "second", true)
		waitForFixedDispatchWaiters(t, lanes, bucket, 3)
		cancel()
		if outcome := waitForFixedDispatchResult(t, head); !errors.Is(outcome.err, context.Canceled) {
			t.Fatalf("cancelled head reached execution: %v", outcome.err)
		}
		waitForFixedDispatchWaiters(t, lanes, bucket, 2)
		lanes.mu.Lock()
		sameCutoff := startupUntil.Equal(lanes.lanes[bucket].startupUntil)
		lanes.mu.Unlock()
		if !sameCutoff {
			t.Fatal("cancelling the head extended the startup window")
		}
		barrier := submit(t.Context(), "other-project", "barrier", true)
		close(expect(t, batches, "first", "second").proceed)
		close(expect(t, batches, "barrier").proceed)
		complete(t, first, second, barrier)
	})

	t.Run("cancelled_only_waiter_releases_lane", func(t *testing.T) {
		lanes, batches, submit := setup(t, blockedWindow)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		head := submit(ctx, project, "cancelled", true)
		waitForFixedDispatchWaiters(t, lanes, bucket, 1)
		cancel()
		if outcome := waitForFixedDispatchResult(t, head); !errors.Is(outcome.err, context.Canceled) {
			t.Fatalf("cancelled waiter reached execution: %v", outcome.err)
		}
		waitForFixedDispatchWaiters(t, lanes, bucket, 0)
		next := submit(t.Context(), project, "ineligible", false)
		close(expect(t, batches, "ineligible").proceed)
		complete(t, next)
	})

	t.Run("earlier_deadline_wakes_startup", func(t *testing.T) {
		lanes, batches, submit := setup(t, blockedWindow)
		head := submit(t.Context(), project, "head", true)
		waitForFixedDispatchWaiters(t, lanes, bucket, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		earlier := submit(ctx, project, "earlier-deadline", true)
		close(expect(t, batches, "head", "earlier-deadline").proceed)
		complete(t, head, earlier)
		waitForFixedDispatchWaiters(t, lanes, bucket, 0)
		singleton := submit(ctx, "another-project", "early-head", true)
		close(expect(t, batches, "early-head").proceed)
		complete(t, singleton)
	})

	t.Run("singleton_flushes_at_window_expiry", func(t *testing.T) {
		_, batches, submit := setup(t, fixedDispatchStartupWindow)
		singleton := submit(t.Context(), project, "singleton", true)
		close(expect(t, batches, "singleton").proceed)
		complete(t, singleton)
	})
}

func TestMongoFixedDispatchLaneAdaptiveStartup(t *testing.T) {
	const bucket, project = "runner:adaptive", "project"
	type execution struct {
		ids     []string
		elapsed time.Duration
	}
	for _, scenario := range []struct {
		name string
		kind string
		want time.Duration
	}{
		{"singleton_keeps_base_window", "singleton", fixedDispatchStartupWindow},
		{"compatible_burst_flushes_after_quiet", "burst", 8500 * time.Microsecond},
		{"sustained_burst_stops_at_hard_cutoff", "quiet-max", fixedDispatchMaxBurstWindow},
		{"one_late_arrival_keeps_original_burst_window", "one-late", fixedDispatchBurstWindow},
		{"narrow_prefix_with_one_late_arrival_keeps_original_window", "narrow-one-late", fixedDispatchBurstWindow},
		{"narrow_prefix_with_coincident_late_arrivals_keeps_original_window", "small", fixedDispatchBurstWindow},
		{"four_waiters_with_distinct_late_arrivals_wait_for_quiet", "narrow-four", 8900 * time.Microsecond},
		{"six_waiters_can_gather_the_following_fourteen", "narrow-split", fixedDispatchMaxBurstWindow},
		{"near_deadline_prevents_extension", "earlier-deadline", fixedDispatchStartupWindow},
		{"existing_deadline_prevents_quiet_extension", "quiet-existing-deadline", fixedDispatchBurstWindow},
		{"new_near_deadline_ends_extension", "deadline", 3 * time.Millisecond},
		{"incompatible_arrival_ends_extension", "project", 3 * time.Millisecond},
		{"cancellation_of_second_waiter_ends_extension", "cancel", 3 * time.Millisecond},
		{"near_deadline_cuts_short_quiet_window", "quiet-deadline", 6 * time.Millisecond},
		{"incompatible_arrival_cuts_short_quiet_window", "quiet-project", 6 * time.Millisecond},
		{"cancellation_below_minimum_cuts_short_quiet_window", "quiet-cancel", 6 * time.Millisecond},
		{"cancellation_below_narrow_minimum_cuts_short_quiet_window", "narrow-cancel", 6 * time.Millisecond},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				bulk := &fixedDispatchBulkSupport{}
				bulk.enabled.Store(true)
				lanes := fixedDispatchLanes{bulk: bulk}
				started := time.Now()
				batches := make(chan execution, 2)
				execute := func(_ string, group []*fixedDispatchRequest) {
					batch := execution{elapsed: time.Since(started)}
					for _, request := range group {
						batch.ids = append(batch.ids, request.run.ID)
						request.done <- fixedDispatchOutcome{}
					}
					batches <- batch
				}
				submit := func(ctx context.Context, scope, id string) <-chan fixedDispatchOutcome {
					out := make(chan fixedDispatchOutcome, 1)
					request := testFixedDispatchRequest(ctx, scope, id, id, bucket, 1)
					go func() {
						result, admitted := lanes.submit(bucket, request, fixedDispatchStartupWindow, execute)
						if !admitted {
							result.err = errors.New("unexpected dispatch lane overload")
						}
						out <- result
					}()
					synctest.Wait()
					return out
				}

				want := []string{"first"}
				responses := []<-chan fixedDispatchOutcome{submit(t.Context(), project, "first")}
				add := func(count int) {
					for range count {
						id := strconv.Itoa(len(want))
						want = append(want, id)
						responses = append(responses, submit(t.Context(), project, id))
					}
				}
				if scenario.kind != "singleton" {
					time.Sleep(time.Millisecond)
					ctx := t.Context()
					var cancel context.CancelFunc
					switch scenario.kind {
					case "earlier-deadline":
						ctx, cancel = context.WithTimeout(ctx, 3*time.Millisecond)
						defer cancel()
					case "cancel", "quiet-cancel", "narrow-cancel":
						ctx, cancel = context.WithCancel(ctx)
					}
					second := submit(ctx, project, "second")
					if cancel == nil || scenario.kind == "earlier-deadline" {
						want = append(want, "second")
						responses = append(responses, second)
					}
					if scenario.kind == "one-late" {
						add(fixedDispatchBatchLimit - 2)
					}
					if scenario.kind == "narrow-one-late" {
						add(3)
					}
					if scenario.kind == "narrow-split" {
						add(2)
					}
					if scenario.kind != "earlier-deadline" {
						time.Sleep(2 * time.Millisecond)
					}
					switch scenario.kind {
					case "burst":
						add(18)
					case "one-late":
						add(1)
					case "narrow-one-late":
						time.Sleep(2477 * time.Microsecond)
						add(1)
					case "small":
						add(2)
					case "narrow-four", "narrow-cancel":
						add(1)
						time.Sleep(400 * time.Microsecond)
						add(1)
						if scenario.kind == "narrow-cancel" {
							time.Sleep(2600 * time.Microsecond)
							cancel()
							if outcome := <-second; !errors.Is(outcome.err, context.Canceled) {
								t.Fatalf("cancelled waiter reached execution: %v", outcome.err)
							}
						}
					case "narrow-split":
						// Exercise the observed 6+14 split with both late
						// front requests visible when the first burst timer
						// fires. The second is placed just before the timer
						// to keep that ordering deterministic.
						time.Sleep(2477 * time.Microsecond)
						add(1)
						time.Sleep(10 * time.Microsecond)
						add(1)
						time.Sleep(153 * time.Microsecond)
						add(1)
						time.Sleep(2050 * time.Microsecond)
						add(13)
					case "quiet-existing-deadline":
						add(fixedDispatchBatchLimit - 3)
						ctx, release := context.WithTimeout(t.Context(), 3*time.Millisecond)
						defer release()
						want = append(want, "third")
						responses = append(responses, submit(ctx, project, "third"))
					case "quiet-max":
						add(14)
						time.Sleep(700 * time.Microsecond)
						add(1)
						// This is the observed long pause before the last part
						// of a still-compatible burst, then a final arrival
						// after the first quiet timer would have expired.
						time.Sleep(5100 * time.Microsecond)
						add(2)
						time.Sleep(600 * time.Microsecond)
						add(1)
					case "quiet-deadline", "quiet-project", "quiet-cancel":
						add(fixedDispatchBatchLimit - 2)
						time.Sleep(3 * time.Millisecond)
						switch scenario.kind {
						case "quiet-deadline":
							ctx, release := context.WithTimeout(t.Context(), time.Millisecond)
							defer release()
							want = append(want, "third")
							responses = append(responses, submit(ctx, project, "third"))
						case "quiet-project":
							responses = append(responses, submit(t.Context(), "other-project", "barrier"))
						case "quiet-cancel":
							cancel()
							if outcome := <-second; !errors.Is(outcome.err, context.Canceled) {
								t.Fatalf("cancelled waiter reached execution: %v", outcome.err)
							}
						}
					case "deadline":
						ctx, release := context.WithTimeout(t.Context(), time.Millisecond)
						defer release()
						want = append(want, "third")
						responses = append(responses, submit(ctx, project, "third"))
					case "project":
						responses = append(responses, submit(t.Context(), "other-project", "barrier"))
					case "cancel":
						cancel()
						if outcome := <-second; !errors.Is(outcome.err, context.Canceled) {
							t.Fatalf("cancelled waiter reached execution: %v", outcome.err)
						}
					}
				}
				batch := <-batches
				if batch.elapsed != scenario.want || !slices.Equal(batch.ids, want) {
					t.Fatalf("group = %v at %v, want %v at %v", batch.ids, batch.elapsed, want, scenario.want)
				}
				if scenario.kind == "project" || scenario.kind == "quiet-project" {
					barrier := <-batches
					if !slices.Equal(barrier.ids, []string{"barrier"}) || barrier.elapsed != batch.elapsed {
						t.Fatalf("incompatible backlog did not drain separately and immediately: %+v", barrier)
					}
				}
				for _, response := range responses {
					if outcome := <-response; outcome.err != nil {
						t.Fatal(outcome.err)
					}
				}
			})
		})
	}
}
