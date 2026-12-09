// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

type postgresHeartbeatTimingKey struct{}

// PostgresHeartbeatTiming describes sequential Hub phases and the database clock
// intervals around selected row locks. The intervals are part of Lease and Rules.
type PostgresHeartbeatTiming struct {
	Lease, Rules                 time.Duration
	LeaseLock, RulesLock         time.Duration
	ObservedLease, ObservedRules bool
	RuleSerializationConflicts   int
}

func WithPostgresHeartbeatTiming(ctx context.Context, timing *PostgresHeartbeatTiming) context.Context {
	return context.WithValue(ctx, postgresHeartbeatTimingKey{}, timing)
}

func PostgresHeartbeatTimingFrom(ctx context.Context) *PostgresHeartbeatTiming {
	timing, _ := ctx.Value(postgresHeartbeatTimingKey{}).(*PostgresHeartbeatTiming)
	return timing
}
