// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"time"
)

type taskCreationProfileKey struct{}
type taskCreationBatchClockKey struct{}

type taskCreationPhase int

const (
	taskCreationOther taskCreationPhase = iota
	taskCreationAdmission
	taskCreationPin
	taskCreationPlan
	taskCreationStage
	taskCreationWitness
	taskCreationHead
	taskCreationCleanup
	taskCreationPhaseCount
)

var taskCreationTimingOrigin = time.Now()

type taskCreationProfile struct {
	started      time.Duration
	queue, total time.Duration
	stages       [taskCreationPhaseCount]time.Duration
	attempts     int
}

type taskCreationBatchClock struct {
	started, last time.Time
	phase         taskCreationPhase
	stages        [taskCreationPhaseCount]time.Duration
	attempts      int
}

// WithTaskCreationTiming reports queue and publication durations for a diagnostic request.
func WithTaskCreationTiming(ctx context.Context, report func(queue, publication, started time.Duration, attempts int)) context.Context {
	return context.WithValue(ctx, taskCreationProfileKey{}, func(profile taskCreationProfile) {
		report(profile.queue, profile.total-profile.queue, profile.started, profile.attempts)
	})
}

func taskCreationProfileSink(ctx context.Context) func(taskCreationProfile) {
	sink, _ := ctx.Value(taskCreationProfileKey{}).(func(taskCreationProfile))
	return sink
}

func startTaskCreationBatchClock(ctx context.Context, calls []*queuedTaskCreation) (context.Context, *taskCreationBatchClock) {
	for _, call := range calls {
		if !call.enqueuedAt.IsZero() {
			now := time.Now()
			clock := &taskCreationBatchClock{started: now, last: now}
			return context.WithValue(ctx, taskCreationBatchClockKey{}, clock), clock
		}
	}
	return ctx, nil
}

// A clock is owned by one publication worker. Measurements follow its
// sequential phases without adding concurrent driver call durations.
func setTaskCreationPhase(ctx context.Context, phase taskCreationPhase) {
	if clock, ok := ctx.Value(taskCreationBatchClockKey{}).(*taskCreationBatchClock); ok {
		clock.advance(phase)
	}
}

func (clock *taskCreationBatchClock) advance(phase taskCreationPhase) {
	now := time.Now()
	clock.stages[clock.phase] += now.Sub(clock.last)
	clock.last, clock.phase = now, phase
	if phase == taskCreationPin {
		clock.attempts++
	}
}

func (clock *taskCreationBatchClock) report(calls []*queuedTaskCreation) {
	if clock == nil {
		return
	}
	clock.advance(taskCreationOther)
	for _, call := range calls {
		if sink := taskCreationProfileSink(call.ctx); sink != nil {
			sink(taskCreationProfile{started: clock.started.Sub(taskCreationTimingOrigin), queue: clock.started.Sub(call.enqueuedAt), total: clock.last.Sub(call.enqueuedAt),
				stages: clock.stages, attempts: clock.attempts})
		}
	}
}
