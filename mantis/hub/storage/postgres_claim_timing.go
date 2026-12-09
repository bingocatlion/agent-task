// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

type postgresClaimTimingKey struct{}

// PostgresClaimTiming describes a REST claim and the intervals within the
// keyed claim transaction. ProjectLock is measured on the database clock.
type PostgresClaimTiming struct {
	Authentication, Transaction, Detail  time.Duration
	Mutation, ReceiptCommit, ProjectLock time.Duration
	ObservedProjectLock                  bool
}

func WithPostgresClaimTiming(ctx context.Context, timing *PostgresClaimTiming) context.Context {
	return context.WithValue(ctx, postgresClaimTimingKey{}, timing)
}

func PostgresClaimTimingFrom(ctx context.Context) *PostgresClaimTiming {
	timing, _ := ctx.Value(postgresClaimTimingKey{}).(*PostgresClaimTiming)
	return timing
}
