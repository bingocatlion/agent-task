// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"

	"agentflow/internal/runstore"
)

type fixedAdmissionRunnerOpeningKey struct{}

type fixedAdmissionRunnerOpeningRead struct {
	coordinator *FixedAdmissionCoordinator
	miss        *FixedDispatchMiss
	runnerID    string
	done        chan struct{}
	opening     fixedAdmissionTargetOpening
}

// PrefetchRunnerOpening overlaps a read-only Runner opening with HTTP
// preparation after an authorized physical command miss. Call stop on every
// exit. The result is only a hint for the normal submit authority bracket.
func (c *FixedAdmissionCoordinator) PrefetchRunnerOpening(ctx context.Context, dispatch runstore.Dispatch, miss *FixedDispatchMiss,
	runnerID string,
) (context.Context, context.CancelFunc) {
	if miss == nil || miss.runs != c.runs || miss.dispatch != dispatch || !c.runs.supportsFixedDispatchMiss() || !validRunnerID(runnerID) || ctx.Err() != nil {
		return ctx, func() {}
	}
	readCtx, cancel := context.WithTimeout(ctx, commandTimeout)
	// Use the same keyed LOCAL_SERIAL gate as a normal opening. Optional
	// work can skip a full gate, so it never falls back to a direct read.
	batch := c.submitTargetReads.join(readCtx, runnerID, c.readMeasuredTargetRunner)
	if batch == nil {
		cancel()
		return ctx, func() {}
	}
	read := &fixedAdmissionRunnerOpeningRead{coordinator: c, miss: miss, runnerID: runnerID, done: make(chan struct{})}
	go func() {
		defer cancel()
		defer close(read.done)
		result, err := c.submitTargetReads.await(readCtx, runnerID, batch)
		if err == nil && result.row.state == runnerRegistryActive && result.row.ownerID > 0 {
			read.opening = fixedTargetOpeningProjection(result.row)
		}
	}()
	return context.WithValue(ctx, fixedAdmissionRunnerOpeningKey{}, read), cancel
}

func (c *FixedAdmissionCoordinator) prefetchedRunnerOpening(ctx context.Context, miss *FixedDispatchMiss, dispatch runstore.Dispatch,
	runnerID string,
) *fixedAdmissionRunnerOpeningRead {
	read, _ := ctx.Value(fixedAdmissionRunnerOpeningKey{}).(*fixedAdmissionRunnerOpeningRead)
	if read == nil || miss == nil || read.coordinator != c || read.miss != miss || miss.dispatch != dispatch || read.runnerID != runnerID {
		return nil
	}
	return read
}

func (r *fixedAdmissionRunnerOpeningRead) await(ctx context.Context) (fixedAdmissionTargetOpening, bool) {
	select {
	case <-r.done:
		if ctx.Err() == nil && r.opening.version > 0 {
			return r.opening, true
		}
	case <-ctx.Done():
	}
	return fixedAdmissionTargetOpening{}, false
}
