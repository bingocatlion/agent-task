// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

type poolTimingTracer struct{}
type poolTimingStart struct{}
type poolAcquisition struct {
	started time.Time
	timing  *storage.PostgresPoolTiming
}

func (poolTimingTracer) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	if timing := storage.PostgresPoolTimingFrom(ctx); timing != nil {
		return context.WithValue(ctx, poolTimingStart{}, poolAcquisition{time.Now(), timing})
	}
	return ctx
}

func (poolTimingTracer) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireEndData) {
	if acquisition, ok := ctx.Value(poolTimingStart{}).(poolAcquisition); ok {
		acquisition.timing.Record(time.Since(acquisition.started))
	}
}

// pgxpool discovers the acquire tracer through pgx's query tracer field.
func (poolTimingTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (poolTimingTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
