// SPDX-License-Identifier: GPL-3.0-only
package runstore

import (
	"errors"
	"strings"
	"time"
)

var ErrRunCannotBeLeased = errors.New("run cannot be leased")

// Lease is the owner and fencing generation associated with a run.
type Lease struct {
	Owner      string
	Generation int
	Until      time.Time
}

// HeldBy tests the generation and the deadline together. An expired owner
// must acquire a new generation before resuming workspace writes.
func (current Lease) HeldBy(instanceID string, generation int, now time.Time) bool {
	return instanceID != "" && current.Owner == instanceID && current.Generation == generation && current.Until.After(now)
}

// Acquire computes the next lease after the backend reads the current run.
// Persist the result under the same transaction or compare-and-set used to
// read it. The timestamp must be sampled after obtaining the current state.
func (current Lease) Acquire(status, instanceID string, generation int, now time.Time, ttl time.Duration) (Lease, error) {
	if strings.TrimSpace(instanceID) == "" || ttl <= 0 {
		return Lease{}, ErrRunLeaseLost
	}
	switch status {
	case "running", "waiting", "failed", "cancelled", "succeeded":
	default:
		return Lease{}, ErrRunCannotBeLeased
	}
	if current.Owner != "" && current.Owner != instanceID && current.Until.After(now) {
		return Lease{}, ErrRunLeaseHeld
	}
	if generation != current.Generation && !(current.Generation == 0 && generation == 1 && current.Owner != instanceID) {
		return Lease{}, ErrRunLeaseLost
	}
	next := Lease{Owner: instanceID, Generation: current.Generation, Until: now.Add(ttl)}
	if !current.HeldBy(instanceID, generation, now) || status != "running" {
		next.Generation++
	}
	return next, nil
}
