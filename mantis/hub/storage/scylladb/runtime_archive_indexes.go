// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

// compareArchiveIndexes rebuilds derived records using verified tasks, history and
// repository bindings, and counts discrepancies without reading the indexes as authority.
func compareArchiveIndexes(ctx context.Context, projects []storage.RuntimeArchiveProject, actual map[string][]byte) (map[string]storage.RuntimeArchiveIndexCounts, error) {
	counts := map[string]storage.RuntimeArchiveIndexCounts{
		taskDirectoryFamily: {}, leaseBucketFamily: {}, repositoryCoordinateFamily: {},
	}
	for _, project := range projects {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		expected, err := rebuildArchiveProjectIndexes(project)
		if err != nil {
			return nil, err
		}
		for key, value := range expected {
			encoded, err := json.Marshal(value)
			if err != nil {
				return nil, ErrNodeIntegrity
			}
			family, _, _ := strings.Cut(key, "/")
			count := counts[family]
			stored, found := actual[key]
			switch {
			case !found:
				count.Missing++
			case bytes.Equal(stored, encoded):
				count.Matching++
			default:
				count.Stale++
			}
			counts[family] = count
			delete(actual, key)
		}
	}
	for key := range actual {
		family, _, _ := strings.Cut(key, "/")
		count := counts[family]
		count.Stale++
		counts[family] = count
	}
	return counts, nil
}

// rebuildArchiveProjectIndexes arranges canonical records in the native directory and bucket formats.
func rebuildArchiveProjectIndexes(project storage.RuntimeArchiveProject) (map[string]any, error) {
	expected := map[string]any{taskDirectoryKey(project.Project.ID): len(project.Tasks)}
	positions := make([]taskPosition, 0, len(project.Tasks))
	buckets := make(map[int64]leaseBucket)
	for _, task := range project.Tasks {
		positions = append(positions, taskPosition{Cursor: task.CreatedCursor, Ordinal: task.Ordinal})
		candidate := currentLeaseCandidate(task.RuntimeTask)
		if !candidate.Deadline.IsZero() {
			minute := leaseBucketMinute(candidate.Deadline)
			if buckets[minute] == nil {
				buckets[minute] = make(leaseBucket)
			}
			buckets[minute][task.ID] = candidate
		}
	}
	// Creation coordinates identify slots, while projected tasks carry the effective order.
	slices.SortFunc(positions, func(a, b taskPosition) int {
		return cmp.Or(cmp.Compare(a.Cursor, b.Cursor), cmp.Compare(a.Ordinal, b.Ordinal))
	})
	for i := range positions {
		positions[i].TaskID = project.Tasks[i].ID
	}
	for start := 0; start < len(positions); start += taskPositionPageSize {
		expected[taskDirectoryPageKey(project.Project.ID, start)] = positions[start:min(start+taskPositionPageSize, len(positions))]
	}
	minutes := slices.Sorted(maps.Keys(buckets))
	if minutes == nil {
		minutes = []int64{}
	}
	expected[leaseBucketsKey(project.Project.ID)] = minutes
	for minute, entries := range buckets {
		expected[leaseBucketKey(project.Project.ID, minute)] = entries
	}
	for _, binding := range project.Repositories {
		key := repositoryCoordinateKey(binding)
		if _, duplicate := expected[key]; duplicate {
			return nil, ErrNodeIntegrity
		}
		expected[key] = binding.ID
	}
	return expected, nil
}
