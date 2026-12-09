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

type taskCreationPinPart int

const (
	taskCreationPinOther taskCreationPinPart = iota
	taskCreationPinInitialRead
	taskCreationPinRegister
	taskCreationPinConfirm
	taskCreationPinWait
	taskCreationPinPartCount
)

type taskCreationProfile struct {
	started      time.Duration
	queue, total time.Duration
	stages       [taskCreationPhaseCount]time.Duration
	pinParts     [taskCreationPinPartCount]time.Duration
	attempts     int
}

type taskCreationBatchClock struct {
	started, last  time.Time
	phase          taskCreationPhase
	stages         [taskCreationPhaseCount]time.Duration
	attempts       int
	lateAdmission  time.Time
	beforeLate     [taskCreationPhaseCount]time.Duration
	pinPart        taskCreationPinPart
	pinParts       [taskCreationPinPartCount]time.Duration
	pinsBeforeLate [taskCreationPinPartCount]time.Duration
}

// TaskCreationTiming measures elapsed worker time, including repeated phases.
type TaskCreationTiming struct {
	Queue, Publication, Started                                time.Duration
	Attempts                                                   int
	Admission, Pin, Plan, Stage, Witness, Head, Cleanup, Other time.Duration
	PinInitialRead, PinRegister, PinConfirm, PinWait, PinOther time.Duration
}

// WithTaskCreationTiming reports queue and publication durations for a diagnostic request.
func WithTaskCreationTiming(ctx context.Context, report func(TaskCreationTiming)) context.Context {
	return context.WithValue(ctx, taskCreationProfileKey{}, func(profile taskCreationProfile) {
		report(TaskCreationTiming{
			Queue: profile.queue, Publication: profile.total - profile.queue, Started: profile.started, Attempts: profile.attempts,
			Admission: profile.stages[taskCreationAdmission], Pin: profile.stages[taskCreationPin],
			Plan: profile.stages[taskCreationPlan], Stage: profile.stages[taskCreationStage],
			Witness: profile.stages[taskCreationWitness], Head: profile.stages[taskCreationHead],
			Cleanup: profile.stages[taskCreationCleanup], Other: profile.stages[taskCreationOther],
			PinInitialRead: profile.pinParts[taskCreationPinInitialRead], PinRegister: profile.pinParts[taskCreationPinRegister],
			PinConfirm: profile.pinParts[taskCreationPinConfirm], PinWait: profile.pinParts[taskCreationPinWait],
			PinOther: profile.pinParts[taskCreationPinOther],
		})
	})
}

func taskCreationProfileSink(ctx context.Context) func(taskCreationProfile) {
	sink, _ := ctx.Value(taskCreationProfileKey{}).(func(taskCreationProfile))
	return sink
}

func startTaskCreationBatchClock(ctx context.Context) (context.Context, *taskCreationBatchClock) {
	now := time.Now()
	clock := &taskCreationBatchClock{started: now, last: now}
	return context.WithValue(ctx, taskCreationBatchClockKey{}, clock), clock
}

// A clock is owned by one publication worker. Measurements follow its
// sequential phases without adding concurrent driver call durations.
func setTaskCreationPhase(ctx context.Context, phase taskCreationPhase) {
	if clock, ok := ctx.Value(taskCreationBatchClockKey{}).(*taskCreationBatchClock); ok {
		clock.advance(phase)
	}
}

func (clock *taskCreationBatchClock) advance(phase taskCreationPhase) {
	clock.recordElapsed()
	clock.phase, clock.pinPart = phase, taskCreationPinOther
	if phase == taskCreationPin {
		clock.attempts++
	}
}

func (clock *taskCreationBatchClock) recordElapsed() {
	now := time.Now()
	elapsed := now.Sub(clock.last)
	clock.stages[clock.phase] += elapsed
	if clock.phase == taskCreationPin {
		clock.pinParts[clock.pinPart] += elapsed
	}
	clock.last = now
}

func setTaskCreationPinPart(ctx context.Context, part taskCreationPinPart) {
	if clock, ok := ctx.Value(taskCreationBatchClockKey{}).(*taskCreationBatchClock); ok && clock.phase == taskCreationPin {
		clock.recordElapsed()
		clock.pinPart = part
	}
}

func (clock *taskCreationBatchClock) markLateAdmission() {
	clock.advance(taskCreationPlan)
	clock.lateAdmission, clock.beforeLate = clock.last, clock.stages
	clock.pinsBeforeLate = clock.pinParts
}

func (clock *taskCreationBatchClock) report(calls []*queuedTaskCreation, initial int) {
	clock.advance(taskCreationOther)
	for i, call := range calls {
		if sink := taskCreationProfileSink(call.ctx); sink != nil {
			admitted, stages, pinParts := clock.started, clock.stages, clock.pinParts
			if i >= initial {
				admitted = clock.lateAdmission
				for phase, elapsed := range clock.beforeLate {
					stages[phase] -= elapsed
				}
				for part, elapsed := range clock.pinsBeforeLate {
					pinParts[part] -= elapsed
				}
			}
			sink(taskCreationProfile{started: clock.started.Sub(taskCreationTimingOrigin), queue: admitted.Sub(call.enqueuedAt), total: clock.last.Sub(call.enqueuedAt),
				stages: stages, pinParts: pinParts, attempts: clock.attempts})
		}
	}
}
