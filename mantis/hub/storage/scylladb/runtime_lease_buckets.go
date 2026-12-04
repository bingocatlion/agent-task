// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"time"

	"mantis.local/mantis/hub/storage"
)

type leaseCandidate struct {
	Generation int64
	Deadline   time.Time
}

type leaseBucket map[string]leaseCandidate

// leaseBucketFamily groups the per-project minute directory and lease candidates.
const leaseBucketFamily = "lease-bucket"

func leaseBucketsKey(project string) string { return leaseBucketFamily + "/" + project }

func leaseBucketKey(project string, minute int64) string {
	return leaseBucketsKey(project) + "/" + strconv.FormatInt(minute, 10)
}

func leaseBucketMinute(at time.Time) int64 { return at.Unix() / 60 }

func currentLeaseCandidate(row storage.RuntimeTask) leaseCandidate {
	if row.Status != "doing" || row.LeaseUntil == nil {
		return leaseCandidate{}
	}
	return leaseCandidate{Generation: row.Generation, Deadline: *row.LeaseUntil}
}

func (tx *runtimeMutation) putLeasedTask(row storage.RuntimeTask) error {
	if tx.leaseUpdates == nil {
		tx.leaseUpdates = make(map[string]map[string]storage.RuntimeTask)
	}
	if tx.leaseUpdates[row.Project] == nil {
		tx.leaseUpdates[row.Project] = make(map[string]storage.RuntimeTask)
	}
	// An expiry followed by a reclaim stages one final lease candidate.
	tx.leaseUpdates[row.Project][row.ID] = row
	return tx.put(taskRecordKey(row.Project, row.ID), row)
}

func (tx *runtimeMutation) updateLeaseBuckets(ctx context.Context) error {
	for project, updates := range tx.leaseUpdates {
		minutes, indexed, err := record[[]int64](ctx, tx.snapshot, leaseBucketsKey(project))
		if err != nil {
			return err
		}
		if !indexed {
			continue // Older projects fall back to scanning until their projection is rebuilt.
		}
		buckets := updatedLeaseBuckets{original: minutes, touched: make(map[int64]leaseBucket)}
		for id, row := range updates {
			old, err := loadTaskRecord(ctx, tx.snapshot, project, id)
			if err != nil {
				return err
			}
			if err := buckets.replace(ctx, tx.snapshot, project, id, currentLeaseCandidate(old), currentLeaseCandidate(row)); err != nil {
				return err
			}
		}
		if len(buckets.touched) != 0 {
			if err := tx.writeLeaseBuckets(project, minutes, buckets.touched); err != nil {
				return err
			}
		}
	}
	return nil
}

type updatedLeaseBuckets struct {
	original []int64
	touched  map[int64]leaseBucket
}

func (b *updatedLeaseBuckets) replace(ctx context.Context, snap Snapshot, project, id string, before, after leaseCandidate) error {
	if before.Generation == after.Generation && before.Deadline.Equal(after.Deadline) {
		return nil
	}
	if !before.Deadline.IsZero() {
		bucket, err := b.at(ctx, snap, project, leaseBucketMinute(before.Deadline))
		if err != nil {
			return err
		}
		delete(bucket, id)
	}
	if !after.Deadline.IsZero() {
		bucket, err := b.at(ctx, snap, project, leaseBucketMinute(after.Deadline))
		if err != nil {
			return err
		}
		bucket[id] = after
	}
	return nil
}

func (b *updatedLeaseBuckets) at(ctx context.Context, snap Snapshot, project string, minute int64) (leaseBucket, error) {
	bucket, touched := b.touched[minute]
	if touched {
		return bucket, nil
	}
	bucket = make(leaseBucket)
	if _, exists := slices.BinarySearch(b.original, minute); exists {
		var err error
		bucket, err = readLeaseBucket(ctx, snap, project, minute)
		if err != nil {
			return nil, err
		}
	}
	b.touched[minute] = bucket
	return bucket, nil
}

func readLeaseBucket(ctx context.Context, snap Snapshot, project string, minute int64) (leaseBucket, error) {
	bucket, found, err := record[leaseBucket](ctx, snap, leaseBucketKey(project, minute))
	if err != nil {
		return nil, err
	}
	if !found || len(bucket) == 0 {
		return nil, ErrNodeIntegrity
	}
	return bucket, nil
}

func (tx *runtimeMutation) writeLeaseBuckets(project string, previous []int64, touched map[int64]leaseBucket) error {
	minutes := make([]int64, 0, len(previous)+len(touched))
	for _, minute := range previous {
		if _, changed := touched[minute]; !changed {
			minutes = append(minutes, minute)
		}
	}
	for minute, entries := range touched {
		if len(entries) == 0 {
			tx.changes = append(tx.changes, Mutation{Key: leaseBucketKey(project, minute), Delete: true})
			continue
		}
		minutes = append(minutes, minute)
		if err := tx.put(leaseBucketKey(project, minute), entries); err != nil {
			return err
		}
	}
	slices.Sort(minutes)
	return tx.put(leaseBucketsKey(project), minutes)
}

func (tx *runtimeMutation) rebuildLeaseBuckets(ctx context.Context, project string, positions []taskPosition) error {
	previous, _, err := record[[]int64](ctx, tx.snapshot, leaseBucketsKey(project))
	if err != nil {
		return err
	}
	touched := make(map[int64]leaseBucket, len(previous))
	for _, minute := range previous {
		touched[minute] = nil
	}
	for _, pos := range positions {
		row, err := loadTaskRecord(ctx, tx.snapshot, project, pos.TaskID)
		if err != nil {
			return err
		}
		candidate := currentLeaseCandidate(row)
		if candidate.Deadline.IsZero() {
			continue
		}
		minute := leaseBucketMinute(candidate.Deadline)
		if touched[minute] == nil {
			touched[minute] = make(leaseBucket)
		}
		touched[minute][row.ID] = candidate
	}
	return tx.writeLeaseBuckets(project, previous, touched)
}

func expiredLeaseCandidates(ctx context.Context, snap Snapshot, project runtimeProject, at time.Time, limit int) ([]projectTask, error) {
	minutes, indexed, err := record[[]int64](ctx, snap, leaseBucketsKey(project.ID))
	if err != nil {
		return nil, err
	}
	if !indexed {
		return projectTasks(ctx, snap, project)
	}
	cutoff := at.Add(-leaseClockMargin)
	var tasks []projectTask
	for _, minute := range minutes {
		if minute > leaseBucketMinute(cutoff) {
			break
		}
		bucket, err := readLeaseBucket(ctx, snap, project.ID, minute)
		if err != nil {
			return nil, err
		}
		taskIDs := make([]string, 0, len(bucket))
		for id, candidate := range bucket {
			if !candidate.Deadline.After(cutoff) {
				taskIDs = append(taskIDs, id)
			}
		}
		slices.SortFunc(taskIDs, func(a, b string) int {
			if order := bucket[a].Deadline.Compare(bucket[b].Deadline); order != 0 {
				return order
			}
			return cmp.Compare(a, b)
		})
		for _, id := range taskIDs {
			row, found, err := record[storage.RuntimeTask](ctx, snap, taskRecordKey(project.ID, id))
			if err != nil {
				return nil, err
			}
			if !found {
				continue
			}
			if row.ID != id || row.Project != project.ID {
				return nil, ErrNodeIntegrity
			}
			observed := currentLeaseCandidate(row)
			indexed := bucket[id]
			if row.RunnerRequest != "" || observed.Generation != indexed.Generation || !observed.Deadline.Equal(indexed.Deadline) || observed.Deadline.IsZero() {
				continue
			}
			tasks = append(tasks, projectTask{row: row})
			if len(tasks) == limit {
				return tasks, nil
			}
		}
	}
	return tasks, nil
}
