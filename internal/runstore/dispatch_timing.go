// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"context"
	"time"
)

type dispatchTimingKey struct{}

// WithDispatchTiming attaches a synchronous observer to one keyed dispatch.
func WithDispatchTiming(ctx context.Context, observe func(stage string, elapsed time.Duration)) context.Context {
	return context.WithValue(ctx, dispatchTimingKey{}, observe)
}

func DispatchTimingObserver(ctx context.Context) func(stage string, elapsed time.Duration) {
	observe, _ := ctx.Value(dispatchTimingKey{}).(func(string, time.Duration))
	return observe
}
