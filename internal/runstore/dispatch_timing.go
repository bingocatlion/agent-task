// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"context"
	"time"
)

type dispatchTimingKey struct{}
type dispatchTimingDetailsKey struct{}

// WithDispatchTiming attaches a synchronous observer to one keyed dispatch.
func WithDispatchTiming(ctx context.Context, observe func(stage string, elapsed time.Duration)) context.Context {
	return context.WithValue(ctx, dispatchTimingKey{}, observe)
}

func DispatchTimingObserver(ctx context.Context) func(stage string, elapsed time.Duration) {
	observe, _ := ctx.Value(dispatchTimingKey{}).(func(string, time.Duration))
	return observe
}

// WithDispatchTimingDetails opts in to additional stages from the backend.
func WithDispatchTimingDetails(ctx context.Context) context.Context {
	return context.WithValue(ctx, dispatchTimingDetailsKey{}, true)
}

func DispatchTimingDetails(ctx context.Context) bool {
	return ctx.Value(dispatchTimingDetailsKey{}) == true
}
