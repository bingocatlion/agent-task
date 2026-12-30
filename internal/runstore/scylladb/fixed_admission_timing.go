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
// submit observer, including the command, enqueue and attach CQL stages.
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
	fixedTargetOpeningWaitStage
	fixedTargetOpeningCQLStage
	fixedTargetOpeningOverheadStage
	fixedTargetClosingWaitStage
	fixedTargetClosingCQLStage
	fixedTargetClosingOverheadStage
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

type fixedAdmissionRunnerRead struct {
	row    runnerRow
	timing fixedAdmissionRunnerReadTiming
}

// Timings ride the immutable physical read result. The request can consume
// them only after Do returns, and the shared read never calls the observer.
type fixedAdmissionRunnerReadTiming struct {
	started time.Time
	cql     time.Duration
}

// A quiet caller may lead a batch shared with an opted-in follower. Copy
// only the diagnostics marker, retaining the cohort's independent timeout.
func fixedAdmissionRunnerReadContext(shared context.Context, admitted []context.Context) context.Context {
	for _, request := range admitted {
		if request.Err() == nil && fixedAdmissionSubmitDetails(request) {
			return WithFixedAdmissionSubmitDetails(shared)
		}
	}
	return shared
}

func startFixedAdmissionRunnerRead(ctx context.Context) fixedAdmissionRunnerReadTiming {
	if !fixedAdmissionSubmitDetails(ctx) {
		return fixedAdmissionRunnerReadTiming{}
	}
	return fixedAdmissionRunnerReadTiming{started: time.Now()}
}

func (t *fixedAdmissionRunnerReadTiming) cqlSample() *time.Duration {
	if t.started.IsZero() {
		return nil
	}
	return &t.cql
}

func (t *fixedAdmissionTargetTimings) startRunnerRead(ctx context.Context) time.Time {
	if !fixedAdmissionSubmitDetails(ctx) {
		return time.Time{}
	}
	return t.start()
}

func (t *fixedAdmissionTargetTimings) recordRunnerRead(ctx context.Context, waitStage int,
	entered time.Time, read fixedAdmissionRunnerReadTiming,
) {
	if t == nil || entered.IsZero() || read.started.IsZero() || ctx.Err() != nil {
		return
	}
	wait := read.started.Sub(entered)
	// This interval includes local read preparation, validation and result
	// delivery. Scan measures client-observed CQL time, not server Paxos time.
	overhead := time.Since(read.started) - read.cql
	// The three counters for each phase are consecutive.
	t[waitStage] += wait
	t[waitStage+1] += read.cql
	t[waitStage+2] += overhead
}

func (t *fixedAdmissionTargetTimings) report(ctx context.Context) {
	observe := fixedAdmissionSubmitObserver(ctx)
	if t == nil || observe == nil {
		return
	}
	for i, stage := range [fixedTargetStageCount]string{
		"target_opening", "target_project_accounts", "target_closing", "target_retry",
		"target_opening_wait", "target_opening_cql", "target_opening_overhead",
		"target_closing_wait", "target_closing_cql", "target_closing_overhead",
	} {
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

type fixedAdmissionStorageTimingKey uint8

const (
	fixedAdmissionCommandTiming fixedAdmissionStorageTimingKey = iota
	fixedAdmissionAttachTiming
)

const (
	fixedStorageIndexCandidate = iota
	fixedStorageIndexBucket
	fixedStorageInsertCAS
	fixedStorageAttachRead
	fixedStorageAttachCAS
	fixedStorageIndexPrune
	fixedStorageStageCount
)

type fixedAdmissionStorageTimings [fixedStorageStageCount]time.Duration

func withFixedAdmissionStorageTiming(ctx context.Context, key fixedAdmissionStorageTimingKey) (context.Context, *fixedAdmissionStorageTimings) {
	if !fixedAdmissionSubmitDetails(ctx) || fixedAdmissionSubmitObserver(ctx) == nil {
		return ctx, nil
	}
	timing := &fixedAdmissionStorageTimings{}
	return context.WithValue(ctx, key, timing), timing
}

func fixedAdmissionStorageTiming(ctx context.Context, key fixedAdmissionStorageTimingKey) *fixedAdmissionStorageTimings {
	timing, _ := ctx.Value(key).(*fixedAdmissionStorageTimings)
	return timing
}

func (t *fixedAdmissionStorageTimings) start() time.Time {
	if t == nil {
		return time.Time{}
	}
	return time.Now()
}

func (t *fixedAdmissionStorageTimings) record(stage int, started time.Time) {
	if t != nil {
		t[stage] += time.Since(started)
	}
}

func (t *fixedAdmissionStorageTimings) recordRunIndex(lanes []fixedAdmissionStorageTimings) {
	if t == nil {
		return
	}
	// Each shard stages its candidate before its bucket. The shard writes
	// overlap, so report one pair from the lane with the most CQL time.
	var slowest fixedAdmissionStorageTimings
	for _, lane := range lanes {
		if lane[fixedStorageIndexCandidate]+lane[fixedStorageIndexBucket] > slowest[fixedStorageIndexCandidate]+slowest[fixedStorageIndexBucket] {
			slowest = lane
		}
	}
	t[fixedStorageIndexCandidate] += slowest[fixedStorageIndexCandidate]
	t[fixedStorageIndexBucket] += slowest[fixedStorageIndexBucket]
}

func (t *fixedAdmissionStorageTimings) report(ctx context.Context) {
	if t == nil {
		return
	}
	observe := fixedAdmissionSubmitObserver(ctx)
	for i, stage := range [fixedStorageStageCount]string{
		"command_index_candidate", "command_index_bucket", "command_insert_cas",
		"attach_command_read", "attach_command_cas", "attach_index_prune",
	} {
		if t[i] > 0 {
			observe(stage, t[i])
		}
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
