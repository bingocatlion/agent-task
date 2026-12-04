// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"time"

	"github.com/gocql/gocql"
)

const leaseClockSkew = 2 * time.Second
const leaseClockMargin = 2 * leaseClockSkew

func checkClockSample(start, end, server time.Time) error {
	if server.IsZero() || end.Sub(start) > leaseClockSkew || end.Before(start) || end.Round(0).Before(start.Round(0)) ||
		server.Before(end.Add(-leaseClockSkew)) || server.After(start.Add(leaseClockSkew)) {
		return runtimeFault("CLOCK_UNSAFE", "The ScyllaDB lease clock could not be verified.")
	}
	return nil
}

func (db *cqlCatalog) leaseTime(ctx context.Context) (time.Time, error) {
	start := time.Now()
	var observed time.Time
	err := db.session.QueryWithContext(ctx, `SELECT currentTimestamp() FROM system.local WHERE key = 'local'`).Consistency(gocql.One).Scan(&observed)
	if err != nil {
		return time.Time{}, probeError(ctx, "could not sample the ScyllaDB lease clock")
	}
	if err := checkClockSample(start, time.Now(), observed); err != nil {
		return time.Time{}, err
	}
	return observed.UTC(), nil
}

func leaseTime(ctx context.Context, snapshot Snapshot) (time.Time, error) {
	at, err := snapshot.store.db.leaseTime(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if at.IsZero() || snapshot.head.committedAt.After(at.Add(leaseClockSkew)) {
		return time.Time{}, runtimeFault("CLOCK_UNSAFE", "The ScyllaDB lease clock moved behind the committed head.")
	}
	if snapshot.head.committedAt.After(at) {
		return snapshot.head.committedAt, nil
	}
	return at, nil
}

// fenceLeaseTime samples the database again after staging and before the LWT.
func (tx *runtimeMutation) fenceLeaseTime(at, before time.Time) {
	tx.checkPublication = func(ctx context.Context) (time.Time, error) {
		fresh, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return time.Time{}, err
		}
		if fresh.Before(at) {
			return time.Time{}, runtimeFault("CLOCK_UNSAFE", "The lease clock moved backwards during staging.")
		}
		if !before.IsZero() && !fresh.Add(leaseClockMargin).Before(before) {
			return time.Time{}, leaseLost()
		}
		return fresh, nil
	}
}
