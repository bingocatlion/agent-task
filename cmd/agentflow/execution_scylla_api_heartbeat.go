// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/gocql/gocql"
)

const (
	scyllaAPIHeartbeatTTL     = 45 * time.Second
	scyllaAPIHeartbeatRetry   = 5 * time.Second
	scyllaAPIHeartbeatTimeout = 10 * time.Second
)

// Ordinary API instances publish a boot-specific registry row. The local
// clock bound is conservative: it begins before the server applies the TTL.
type scyllaAPIHeartbeat struct {
	confirmed atomic.Pointer[time.Time]
}

func (h *scyllaAPIHeartbeat) ready() bool {
	last := h.confirmed.Load()
	if last == nil {
		return false
	}
	age := time.Since(*last)
	return age >= 0 && age < scyllaAPIHeartbeatTTL
}

func (h *scyllaAPIHeartbeat) renew(ctx context.Context, publish, checkRuntime func(context.Context) error) error {
	started := time.Now()
	attempt, cancel := context.WithTimeout(ctx, scyllaAPIHeartbeatTimeout)
	defer cancel()
	err := publish(attempt)
	if err == nil && !h.ready() {
		// A successful write alone cannot reopen an API if the keyspace was
		// reserved for offline migration while its last heartbeat was stale.
		err = checkRuntime(attempt)
	}
	if err == nil {
		err = attempt.Err()
	}
	if err != nil {
		h.confirmed.Store(nil)
		return err
	}
	h.confirmed.Store(&started)
	return nil
}

func scyllaAPIHeartbeatTransient(err error) bool {
	var unavailable *gocql.RequestErrUnavailable
	if errors.As(err, &unavailable) || errors.Is(err, gocql.ErrNoConnections) ||
		errors.Is(err, gocql.ErrNoConnectionsInPool) || errors.Is(err, gocql.ErrTimeoutNoResponse) ||
		errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	// Scylla can abort a request before execution as replicas leave the
	// ring. Keep the readiness fence closed while retrying the heartbeat.
	// Match the driver wrapper and the exact cause; other server errors
	// can indicate lost runtime authority and must still stop the API.
	var query interface {
		error
		PotentiallyExecuted() bool
		Unwrap() error
	}
	if !errors.As(err, &query) || query.PotentiallyExecuted() {
		return false
	}
	cause := query.Unwrap()
	return cause != nil && cause.Error() == "abort requested"
}
