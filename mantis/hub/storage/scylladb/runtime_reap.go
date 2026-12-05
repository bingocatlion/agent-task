// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

// Reap conditionally recovers expired leases for the trusted Hub worker.
func (s *TenantStore) Reap(ctx context.Context, key storage.ProjectKey, limit int) (int, error) {
	if !validProject(key) || limit < 1 || limit > maxReapBatch {
		return 0, runtimeFault("VALIDATION", "Recovery requires a valid project and a batch size between 1 and 64.")
	}
	return runRuntimeExpiryBatch(ctx, s, key.Tenant, func(tx *runtimeMutation, batch *runtimeExpiryBatch) (int, error) {
		project, err := projectRecord(ctx, tx.snapshot, key.Project)
		if err != nil {
			return 0, err
		}
		at, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return 0, err
		}
		tasks, err := expiredLeaseCandidates(ctx, tx.snapshot, project, at, limit)
		if err != nil {
			return 0, err
		}
		count, err := expireRuntimeLeases(tx, &project, tasks, at, limit, batch)
		if err != nil || count == 0 {
			return 0, err
		}
		tx.fenceLeaseTime(at, time.Time{})
		return count, tx.put("project/"+project.ID, project)
	})
}

func expireRuntimeLeases(tx *runtimeMutation, project *runtimeProject, candidates []projectTask,
	at time.Time, limit int, batch *runtimeExpiryBatch,
) (int, error) {
	var expired []*storage.RuntimeTask
	for i := range candidates {
		row := &candidates[i].row
		if row.RunnerRequest == "" && row.Status == "doing" && row.LeaseUntil != nil && !row.LeaseUntil.Add(leaseClockMargin).After(at) {
			expired = append(expired, row)
		}
	}
	slices.SortFunc(expired, func(a, b *storage.RuntimeTask) int {
		if order := a.LeaseUntil.Compare(*b.LeaseUntil); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	expired = expired[:min(limit, len(expired))]
	for _, row := range expired {
		if row.Version == math.MaxInt64 {
			return 0, errors.New("ScyllaDB task version is exhausted")
		}
		status, note := "todo", "Lease expired; the task is available for recovery."
		if row.Attempt >= storage.MaxTaskAttempts {
			status, note = "blocked", "Lease expired; retry limit reached."
		}
		row.Status, row.Holder, row.LeaseUntil = status, "", nil
		row.Version++
		if err := batch.event(tx, project, storage.RuntimeProjectEvent{TaskID: row.ID, Actor: "system", Kind: "lease_expired", Status: status, At: at}); err != nil {
			return 0, err
		}
		row.Notes = append(row.Notes, storage.RuntimeNote{ID: project.Cursor, Author: "system", Kind: "lease_expired", Body: note, Created: at})
		if err := tx.putLeasedTask(*row); err != nil {
			return 0, err
		}
		tx.changes = append(tx.changes,
			Mutation{Key: leaseKey(project.ID, row.ID), Delete: true},
			Mutation{Key: recoveryKey(project.ID, row.ID), Delete: true})
	}
	return len(expired), nil
}
