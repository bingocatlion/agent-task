// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"sync/atomic"
	"time"
)

type postgresPoolTimingKey struct{}

// PostgresPoolTiming accumulates connection acquisition time for one request.
// Acquisition can include waiting for capacity, opening a connection or checking it.
type PostgresPoolTiming struct {
	duration atomic.Int64
	count    atomic.Int64
}

func WithPostgresPoolTiming(ctx context.Context, timing *PostgresPoolTiming) context.Context {
	return context.WithValue(ctx, postgresPoolTimingKey{}, timing)
}

func PostgresPoolTimingFrom(ctx context.Context) *PostgresPoolTiming {
	timing, _ := ctx.Value(postgresPoolTimingKey{}).(*PostgresPoolTiming)
	return timing
}

func (t *PostgresPoolTiming) Record(duration time.Duration) {
	t.duration.Add(int64(duration))
	t.count.Add(1)
}

func (t *PostgresPoolTiming) Sample() (time.Duration, int64) {
	return time.Duration(t.duration.Load()), t.count.Load()
}
