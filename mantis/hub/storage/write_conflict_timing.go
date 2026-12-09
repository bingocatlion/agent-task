// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

type writeConflictTimingKey struct{}

// WithWriteConflictTiming attaches a synchronous observer to diagnostic write requests.
func WithWriteConflictTiming(ctx context.Context, observe func(time.Duration)) context.Context {
	return context.WithValue(ctx, writeConflictTimingKey{}, observe)
}

// WriteConflictTiming returns the observer for actual backoff waits, if enabled.
func WriteConflictTiming(ctx context.Context) func(time.Duration) {
	observe, _ := ctx.Value(writeConflictTimingKey{}).(func(time.Duration))
	return observe
}
