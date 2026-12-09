// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

type writeConflictTimingKey struct{}

// WriteConflictPhase identifies where the retried write conflict occurred.
type WriteConflictPhase string

const (
	WriteConflictAdmission WriteConflictPhase = "admission"
	WriteConflictMutation  WriteConflictPhase = "mutation"
	WriteConflictCommit    WriteConflictPhase = "commit"
)

// WithWriteConflictTiming attaches a synchronous observer to diagnostic write requests.
func WithWriteConflictTiming(ctx context.Context, observe func(WriteConflictPhase, time.Duration)) context.Context {
	return context.WithValue(ctx, writeConflictTimingKey{}, observe)
}

// WriteConflictTiming returns the observer for actual backoff waits, if enabled.
func WriteConflictTiming(ctx context.Context) func(WriteConflictPhase, time.Duration) {
	observe, _ := ctx.Value(writeConflictTimingKey{}).(func(WriteConflictPhase, time.Duration))
	return observe
}

type projectWriteQueueTimingKey struct{}

// WithProjectWriteQueueTiming observes a successful admission to a project batch.
func WithProjectWriteQueueTiming(ctx context.Context, observe func(gather, queued time.Duration, width int)) context.Context {
	return context.WithValue(ctx, projectWriteQueueTimingKey{}, observe)
}

func ProjectWriteQueueTiming(ctx context.Context) func(time.Duration, time.Duration, int) {
	observe, _ := ctx.Value(projectWriteQueueTimingKey{}).(func(time.Duration, time.Duration, int))
	return observe
}
