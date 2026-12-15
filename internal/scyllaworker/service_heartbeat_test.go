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
		go (Service{RequireHeartbeat: true}).runHeartbeat(ctx, stop, func(context.Context) error {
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
			go (Service{RequireHeartbeat: true}).runHeartbeat(ctx, stop, func(attempt context.Context) error {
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
		go (Service{FixedRunnerOnly: true}).runHeartbeat(ctx, stop, func(context.Context) error {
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
