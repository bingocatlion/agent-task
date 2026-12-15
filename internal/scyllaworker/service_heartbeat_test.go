// SPDX-License-Identifier: GPL-3.0-only

package scyllaworker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestRequiredHeartbeatCancelsWorkerOnFirstFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancelCause(t.Context())
		defer stop(nil)
		failure := errors.New("heartbeat write rejected")
		calls := 0
		worker := Service{RequireHeartbeat: true, FirstHeartbeatAt: time.Now()}
		go worker.runHeartbeat(ctx, worker.heartbeatGuard(stop), func(context.Context) error {
			calls++
			if calls == 1 {
				return nil
			}
			return failure
		})
		synctest.Wait()
		time.Sleep(ServiceHeartbeatTTL / 3)
		synctest.Wait()
		if calls != 1 || ctx.Err() != nil {
			t.Fatalf("first successful renewal stopped Worker: calls=%d cause=%v", calls, context.Cause(ctx))
		}
		time.Sleep(ServiceHeartbeatTTL)
		synctest.Wait()
		if cause := context.Cause(ctx); calls != 2 || !errors.Is(cause, errHeartbeatFailed) || !errors.Is(cause, failure) {
			t.Fatalf("expected one failed renewal to cancel Worker: calls=%d cause=%v", calls, cause)
		}
	})
}

func TestRequiredHeartbeatBoundsRenewalAndPreservesParentShutdown(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx, stop := context.WithCancelCause(parent)
			defer stop(nil)
			worker := Service{RequireHeartbeat: true, FirstHeartbeatAt: time.Now()}
			go worker.runHeartbeat(ctx, worker.heartbeatGuard(stop), func(attempt context.Context) error {
				<-attempt.Done()
				return attempt.Err()
			})
			synctest.Wait()
			time.Sleep(ServiceHeartbeatTTL / 3)
			synctest.Wait()
			if shutdown {
				cancel()
			}
			time.Sleep(ServiceHeartbeatTTL / 3)
			synctest.Wait()
			cause := context.Cause(ctx)
			if shutdown {
				if cause != context.Canceled {
					t.Fatalf("parent shutdown turned into heartbeat failure: %v", cause)
				}
			} else if !errors.Is(cause, errHeartbeatFailed) || !errors.Is(cause, context.DeadlineExceeded) {
				t.Fatalf("stalled renewal did not stop Worker before TTL expiry: %v", cause)
			}
		})
	}
}

func TestLegacyFixedWorkerHeartbeatRemainsBestEffort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancelCause(t.Context())
		defer stop(nil)
		calls := 0
		worker := Service{FixedRunnerOnly: true}
		go worker.runHeartbeat(ctx, worker.heartbeatGuard(stop), func(context.Context) error {
			calls++
			return context.Canceled
		})
		synctest.Wait()
		time.Sleep(2 * (ServiceHeartbeatTTL / 3))
		synctest.Wait()
		if ctx.Err() != nil || calls != 2 {
			t.Fatalf("legacy Worker did not continue after renewal failure: calls=%d cause=%v", calls, context.Cause(ctx))
		}
	})
}

func TestRequiredHeartbeatStartupWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		for _, first := range []time.Time{{}, now.Add(time.Nanosecond), now.Add(-heartbeatInterval)} {
			worker := Service{RequireHeartbeat: true, FirstHeartbeatAt: first}
			if !errors.Is(worker.CheckStartupHeartbeat(), errHeartbeatFailed) || !errors.Is(worker.Run(t.Context()), errHeartbeatFailed) {
				t.Fatalf("admitted missing, future or stale heartbeat at %v", first)
			}
			worker.RequireHeartbeat = false
			if err := worker.CheckStartupHeartbeat(); err != nil {
				t.Fatalf("legacy Worker required heartbeat timestamp: %v", err)
			}
		}
		worker := Service{RequireHeartbeat: true, FirstHeartbeatAt: now.Add(-heartbeatInterval + time.Nanosecond)}
		if err := worker.CheckStartupHeartbeat(); err != nil {
			t.Fatalf("fresh heartbeat refused: %v", err)
		}
	})
}

func TestRequiredHeartbeatMissedRenewalCannotRepublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancelCause(t.Context())
		defer stop(nil)
		worker := Service{RequireHeartbeat: true, FirstHeartbeatAt: time.Now()}
		guard := worker.heartbeatGuard(stop)
		// Delay the renewal goroutine so its first tick leaves insufficient
		// time for a complete write, despite the old TTL still being live.
		time.Sleep(ServiceHeartbeatTTL - 2*heartbeatInterval + time.Nanosecond)
		calls := 0
		go worker.runHeartbeat(ctx, guard, func(context.Context) error {
			calls++
			return nil
		})
		synctest.Wait()
		time.Sleep(heartbeatInterval)
		synctest.Wait()
		if calls != 0 || !errors.Is(context.Cause(ctx), errHeartbeatFailed) {
			t.Fatalf("late renewal reached storage: calls=%d cause=%v", calls, context.Cause(ctx))
		}
	})
}

func TestRequiredHeartbeatSchedulerUsesConfirmedAttemptStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancelCause(t.Context())
		defer stop(nil)
		worker := Service{RequireHeartbeat: true, FirstHeartbeatAt: time.Now()}
		guard := worker.heartbeatGuard(stop)
		renewCtx, pause := context.WithCancel(ctx)
		defer pause()
		go worker.runHeartbeat(renewCtx, guard, func(context.Context) error {
			time.Sleep(time.Second)
			return nil
		})
		synctest.Wait()
		time.Sleep(heartbeatInterval + time.Second)
		synctest.Wait()
		pause()
		synctest.Wait()
		time.Sleep(ServiceHeartbeatTTL - time.Second - time.Nanosecond)
		if !guard.live(ctx) {
			t.Fatal("successful renewal did not extend the scheduling window")
		}
		time.Sleep(time.Nanosecond)
		// With no stores installed even a Runner page read would panic.
		worker.schedule(ctx, &workerScan{heartbeat: guard})
		if !errors.Is(context.Cause(ctx), errHeartbeatFailed) {
			t.Fatalf("expired heartbeat did not stop scheduler: %v", context.Cause(ctx))
		}
	})
}
