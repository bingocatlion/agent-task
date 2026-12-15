// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func subscribeNativeRun(ctx context.Context, timeline runstore.Timeline, runID string) (<-chan domain.Run, func(), error) {
	positions, hasPositions := timeline.(runstore.StreamPositionReader)
	first, found := timeline.RunStreamView(runID)
	if !hasPositions || !found {
		return nil, nil, errors.New("run not found")
	}
	ctx, cancel := context.WithCancel(ctx)
	updates := make(chan domain.Run, 1)
	updates <- first
	go func() {
		defer close(updates)
		position := func(run domain.Run) runstore.StreamPosition {
			return runstore.StreamPosition{Revision: run.Revision, LogSequence: run.LogSequence, TelemetrySequence: run.TelemetrySequence}
		}
		previous := position(first)
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			latest, found, err := positions.ReadRunStreamPosition(ctx, runID)
			if err != nil || latest == previous && found {
				continue
			}
			if !found {
				return
			}
			next, ok := timeline.RunStreamView(runID)
			if !ok || position(next) == previous {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case updates <- next:
				previous = position(next)
			}
		}
	}()
	return updates, cancel, nil
}
