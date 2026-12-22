// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"time"
)

type fixedAdmissionSubmitTimingKey struct{}
type fixedAdmissionSubmitDetailsKey struct{}

// WithFixedAdmissionSubmitTiming attaches a synchronous observer of the
// target, command, enqueue and attach stages of a single Submit call. Target
// details accumulate the opening, project/account and closing times, and
// report the time spent in discarded brackets whose Runner changed.
func WithFixedAdmissionSubmitTiming(ctx context.Context, observe func(stage string, elapsed time.Duration)) context.Context {
	return context.WithValue(ctx, fixedAdmissionSubmitTimingKey{}, observe)
}

// WithFixedAdmissionSubmitDetails enables detailed timings for the installed
// submit observer. Enqueue details separate caller wait from the shared batch.
func WithFixedAdmissionSubmitDetails(ctx context.Context) context.Context {
	return context.WithValue(ctx, fixedAdmissionSubmitDetailsKey{}, true)
}

func fixedAdmissionSubmitDetails(ctx context.Context) bool {
	return ctx.Value(fixedAdmissionSubmitDetailsKey{}) == true
}

func fixedAdmissionSubmitObserver(ctx context.Context) func(string, time.Duration) {
	observe, _ := ctx.Value(fixedAdmissionSubmitTimingKey{}).(func(string, time.Duration))
	return observe
}

const (
	fixedTargetOpeningStage = iota
	fixedTargetProjectAccountsStage
	fixedTargetClosingStage
	fixedTargetRetryStage
	fixedTargetStageCount
)

type fixedAdmissionTargetTimings [fixedTargetStageCount]time.Duration

func (t *fixedAdmissionTargetTimings) start() time.Time {
	if t == nil {
		return time.Time{}
	}
	return time.Now()
}

func (t *fixedAdmissionTargetTimings) record(stage int, started time.Time) {
	if t != nil {
		t[stage] += time.Since(started)
	}
}

func (t fixedAdmissionTargetTimings) report(ctx context.Context) {
	observe, _ := ctx.Value(fixedAdmissionSubmitTimingKey{}).(func(string, time.Duration))
	if observe == nil {
		return
	}
	for i, stage := range [fixedTargetStageCount]string{"target_opening", "target_project_accounts", "target_closing", "target_retry"} {
		if t[i] > 0 {
			observe(stage, t[i])
		}
	}
}

func fixedAdmissionSubmitTimer(ctx context.Context) func(string) {
	observe, _ := ctx.Value(fixedAdmissionSubmitTimingKey{}).(func(string, time.Duration))
	if observe == nil {
		return func(string) {}
	}
	started := time.Now()
	return func(stage string) {
		finished := time.Now()
		observe(stage, finished.Sub(started))
		started = time.Now()
	}
}

type fixedAdmissionEnqueueTimingKey struct{}

const (
	fixedEnqueueBatchStage = iota
	fixedEnqueueHeadStage
	fixedEnqueueCASStage
	fixedEnqueueConflictStage
	fixedEnqueueAmbiguousStage
	fixedEnqueueStageCount
)

type fixedAdmissionEnqueueTimings [fixedEnqueueStageCount]time.Duration

func (t *fixedAdmissionEnqueueTimings) start() time.Time {
	if t == nil {
		return time.Time{}
	}
	return time.Now()
}

func (t *fixedAdmissionEnqueueTimings) record(stage int, started time.Time) {
	if t != nil {
		t[stage] += time.Since(started)
	}
}

func (t *fixedAdmissionEnqueueTimings) report(observe func(string, time.Duration), wait time.Duration) {
	observe("enqueue_wait", wait)
	observe("enqueue_batch", t[fixedEnqueueBatchStage])
	observe("enqueue_head", t[fixedEnqueueHeadStage])
	observe("enqueue_cas", t[fixedEnqueueCASStage])
	conflict, ambiguous := t[fixedEnqueueConflictStage], t[fixedEnqueueAmbiguousStage]
	if conflict+ambiguous > 0 {
		observe("enqueue_reconcile", conflict+ambiguous)
	}
	if conflict > 0 {
		observe("enqueue_reconcile_conflict", conflict)
	}
	if ambiguous > 0 {
		observe("enqueue_reconcile_ambiguous", ambiguous)
	}
}
