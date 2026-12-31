// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"golang.org/x/sync/errgroup"
)

var _ runstore.FixedHTTPQueries = (*RunsRepo)(nil)

// FixedRunnerLoads joins the Runner counter with current authoritative run
// states. A held reservation can still be queued, or terminal while cleanup
// runs, so the occupied counter cannot stand in for the running count.
func (r *RunsRepo) FixedRunnerLoads(ctx context.Context, runnerIDs []string) (map[string]domain.RunnerLoad, error) {
	loads := make(map[string]domain.RunnerLoad, len(runnerIDs))
	if len(runnerIDs) == 0 {
		return loads, nil
	}
	if !r.fixedAdmission || !r.workerClaims {
		return nil, ErrFixedAdmissionConflict
	}
	ids := make([]string, 0, len(runnerIDs))
	for _, id := range runnerIDs {
		if !validRunnerID(id) {
			return nil, errFixedAdmissionInvalid
		}
		if _, seen := loads[id]; !seen {
			loads[id] = domain.RunnerLoad{}
			ids = append(ids, id)
		}
	}
	values := make([]domain.RunnerLoad, len(ids))
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	q := &FixedAdmissionQueue{session: r.session, heldIndex: true, packedLayout: r.packedAdmission,
		table: strings.TrimSuffix(r.table, runCommandTable) + fixedAdmissionQueueTable}
	group, read := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for index, id := range ids {
		group.Go(func() error {
			load, err := r.fixedRunnerLoad(read, q, id)
			values[index] = load
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	for index, id := range ids {
		loads[id] = values[index]
	}
	return loads, nil
}

func (r *RunsRepo) fixedRunnerLoad(ctx context.Context, queue *FixedAdmissionQueue, runnerID string) (domain.RunnerLoad, error) {
	for range fixedAdmissionCASAttempts {
		head, err := queue.readHead(ctx, runnerID)
		if err != nil {
			return domain.RunnerLoad{}, err
		}
		load := domain.RunnerLoad{OccupiedRuns: head.occupied, QueuedRuns: int(head.queued)}
		if head.occupied == 0 {
			return load, nil
		}
		running, listed, err := r.countRunningHeld(ctx, queue, runnerID)
		if err != nil {
			return domain.RunnerLoad{}, err
		}
		current, err := queue.readHead(ctx, runnerID)
		if err != nil {
			return domain.RunnerLoad{}, err
		}
		if current.version != head.version {
			continue
		}
		if listed != head.occupied {
			return domain.RunnerLoad{}, errFixedAdmissionCorrupt
		}
		load.RunningRuns = running
		return load, nil
	}
	return domain.RunnerLoad{}, ErrFixedAdmissionConflict
}

func (r *RunsRepo) countRunningHeld(ctx context.Context, queue *FixedAdmissionQueue, runnerID string) (int, int, error) {
	var running, listed int
	var after int64
	for {
		tickets, next, err := queue.ListHeld(ctx, runnerID, after, fixedAdmissionPendingLimit)
		if err != nil {
			return 0, 0, err
		}
		if next == after {
			return running, listed, nil
		}
		listed += len(tickets)
		for _, ticket := range tickets {
			address, err := commandAddress(ticket.RunID)
			if err != nil {
				return 0, 0, errFixedAdmissionCorrupt
			}
			command, err := r.readCommandProjection(ctx, address, "")
			if errors.Is(err, runstore.ErrRunDispatchNotFound) {
				return 0, 0, errFixedAdmissionCorrupt
			}
			if err != nil {
				return 0, 0, err
			}
			admission := command.fixedAdmission
			if command.state == commandActive && command.run.Status == "running" && admission != nil &&
				admission.Held != nil && *admission.Held == ticket && admission.Settled == nil {
				running++
			}
		}
		after = next
	}
}
