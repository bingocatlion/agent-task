package engine

import (
	"context"
	"fmt"
	"log"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func (e *Engine) updateRun(id string, mutate func(*domain.Run)) {
	_ = e.updateRunAt(id, false, mutate)
}

// updateRunErr is updateRun for callers that must react to a failed write,
// such as a LOOP node whose artifact handoff did not reach the store.
func (e *Engine) updateRunErr(id string, mutate func(*domain.Run)) error {
	_, err := e.updateRunAtErr(id, false, mutate)
	return err
}

func (e *Engine) updateRunSettling(id string, mutate func(*domain.Run)) bool {
	return e.updateRunAt(id, true, mutate)
}

func (e *Engine) updateRunAt(id string, allowExpiredLease bool, mutate func(*domain.Run)) bool {
	updated, _ := e.updateRunAtErr(id, allowExpiredLease, mutate)
	return updated
}

// updateRunAtErr reports whether the run was stored and, when the store
// rejected the write, that error. A skipped update (missing run or a lease
// held elsewhere) is not an error.
func (e *Engine) updateRunAtErr(id string, allowExpiredLease bool, mutate func(*domain.Run)) (bool, error) {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	r, ok := e.runLifecycle.RunProgress(id)
	if !ok {
		_ = e.takePendingObservations(id)
		return false, nil
	}
	if isLiveStatus(r.Status) && r.OwnerInstanceID != "" && !e.ownsRun(r) && !allowExpiredLease {
		_ = e.takePendingObservations(id)
		return false, nil
	}
	pending := e.takePendingObservations(id)
	if mutate == nil && len(pending) == 0 {
		return true, nil
	}
	for _, item := range pending {
		e.applyObservation(&r, item.nodeID, item.event)
	}
	wasSucceeded := r.Status == "succeeded"
	if mutate != nil {
		mutate(&r)
	}
	if err := e.runLifecycle.PutRun(r); err != nil {
		code := runWriteLockErrorCode(err)
		if len(pending) > 0 && (code == mysqlLockWaitTimeout || code == mysqlDeadlock) {
			// Restore the rolled-back observations ahead of newer observations.
			e.obsMu.Lock()
			e.obsPending = append(pending, e.obsPending...)
			e.obsMu.Unlock()
		}
		log.Printf("put run %s: %v", id, err)
		return false, err
	}
	if e.hasRunSubscribers(id) {
		if current, ok := e.timeline().RunStreamView(id); ok {
			e.publishRun(current)
		}
	}
	if !wasSucceeded && r.Status == "succeeded" && r.ExecutionContext.ParentRunID == "" && !r.IsWorkspace() {
		e.wakeRunClaimLoop()
	}
	return true, nil
}

// Subscribe provides provider-neutral live run snapshots. Slow clients receive
// the newest state rather than blocking execution workers.
func (e *Engine) Subscribe(runID string) (<-chan domain.Run, func(), error) {
	timeline := e.timeline()
	current, ok := timeline.RunStreamView(runID)
	if !ok {
		return nil, nil, fmt.Errorf("run not found")
	}
	ch := make(chan domain.Run, 1)
	ch <- current
	e.subMu.Lock()
	if e.subs[runID] == nil {
		e.subs[runID] = map[chan domain.Run]struct{}{}
	}
	e.subs[runID][ch] = struct{}{}
	e.subMu.Unlock()
	ctx, stop := context.WithCancel(context.Background())
	go e.pollRun(ctx, runID, current)
	cancel := func() {
		stop()
		e.subMu.Lock()
		if _, exists := e.subs[runID][ch]; exists {
			delete(e.subs[runID], ch)
			close(ch)
		}
		if len(e.subs[runID]) == 0 {
			delete(e.subs, runID)
		}
		e.subMu.Unlock()
	}
	return ch, cancel, nil
}

func runStreamPosition(run domain.Run, independentObservations bool) runstore.StreamPosition {
	position := runstore.StreamPosition{Revision: run.Revision}
	if independentObservations {
		position.LogSequence = run.LogSequence
		position.TelemetrySequence = run.TelemetrySequence
	}
	return position
}

func (e *Engine) pollRun(ctx context.Context, runID string, initial domain.Run) {
	timeline := e.timeline()
	positions, _ := timeline.(runstore.StreamPositionReader)
	previous := runStreamPosition(initial, positions != nil)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			latest, found, err := readRunStreamPosition(ctx, timeline, positions, runID)
			if err != nil {
				continue
			}
			if !found {
				return
			}
			if latest == previous {
				continue
			}
			current, ok := timeline.RunStreamView(runID)
			if !ok {
				if positions == nil {
					return
				}
				continue
			}
			snapshot := runStreamPosition(current, positions != nil)
			if snapshot == previous {
				continue
			}
			previous = snapshot
			e.publishRun(current)
		}
	}
}

func readRunStreamPosition(ctx context.Context, timeline runstore.Timeline, positions runstore.StreamPositionReader, runID string) (runstore.StreamPosition, bool, error) {
	if positions != nil {
		return positions.ReadRunStreamPosition(ctx, runID)
	}
	revision, ok := timeline.RunRevision(runID)
	return runstore.StreamPosition{Revision: revision}, ok, nil
}

func (e *Engine) StartClaimLoop(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		e.resumeInterruptedRuns(ctx)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-e.claimKick:
			}
			if !e.executes() {
				return
			}
			if resumed := e.resumeInterruptedRuns(ctx); len(resumed) > 0 {
				log.Printf("claimed %d run(s): %v", len(resumed), resumed)
			}
		}
	}()
}

func (e *Engine) wakeRunClaimLoop() {
	select {
	case e.claimKick <- struct{}{}:
	default:
	}
}

// Subscribe reads its own snapshot and polls the durable position, including
// a write that races between the initial read and registration.
func (e *Engine) hasRunSubscribers(runID string) bool {
	e.subMu.Lock()
	defer e.subMu.Unlock()
	return len(e.subs[runID]) != 0
}

func (e *Engine) publish(runID string) {
	if !e.hasRunSubscribers(runID) {
		return
	}
	current, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return
	}
	e.publishRun(current)
}

func (e *Engine) publishRun(current domain.Run) {
	e.subMu.Lock()
	defer e.subMu.Unlock()
	for ch := range e.subs[current.ID] {
		select {
		case ch <- current:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- current:
			default:
			}
		}
	}
}
