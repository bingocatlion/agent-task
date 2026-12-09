// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"

	"mantis.local/mantis/hub/storage"
)

const taskPositionPageSize = 128
const taskDirectoryReadWindow = 128 * taskPositionPageSize

// taskDirectoryFamily groups the task count and queue-order pages.
const taskDirectoryFamily = "task-directory"

type taskPosition struct {
	TaskID  string
	Cursor  int64
	Ordinal int
}

func taskDirectoryKey(project string) string { return taskDirectoryFamily + "/" + project }

func taskDirectoryPageKey(project string, start int) string {
	return taskDirectoryKey(project) + "/" + strconv.Itoa(start/taskPositionPageSize)
}

func projectTasks(ctx context.Context, snap Snapshot, project runtimeProject) ([]projectTask, error) {
	positions, err := projectTaskPositions(ctx, snap, project, false)
	if err != nil {
		return nil, err
	}
	return loadProjectTasks(ctx, snap, project, positions)
}

func projectTaskPositions(ctx context.Context, snap Snapshot, project runtimeProject, prefetchPages bool) ([]taskPosition, error) {
	count, indexed, err := record[int](ctx, snap, taskDirectoryKey(project.ID))
	if err != nil {
		return nil, err
	}
	var positions []taskPosition
	if indexed {
		positions, err = readTaskDirectory(ctx, snap, project.ID, count, prefetchPages)
	} else {
		positions, err = taskPositionsFromHistory(ctx, snap, project)
	}
	return positions, err
}

func loadProjectTasks(ctx context.Context, snap Snapshot, project runtimeProject, positions []taskPosition) ([]projectTask, error) {
	tasks := make([]projectTask, 0, len(positions))
	for _, pos := range positions {
		if pos.Cursor < 1 || pos.Cursor > project.Cursor || pos.Ordinal < 0 || !storage.ValidRuntimeIdentifier(pos.TaskID) {
			return nil, ErrNodeIntegrity
		}
		row, err := loadTaskRecord(ctx, snap, project.ID, pos.TaskID)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, projectTask{row: row, position: pos.Cursor, ordinal: pos.Ordinal})
	}
	return tasks, nil
}

func readTaskDirectory(ctx context.Context, snap Snapshot, project string, count int, prefetchPages bool) ([]taskPosition, error) {
	if count < 0 {
		return nil, ErrNodeIntegrity
	}
	var positions []taskPosition
	for start := 0; start < count; {
		if prefetchPages && start%taskDirectoryReadWindow == 0 && count-start > taskPositionPageSize {
			if err := prefetchTaskDirectoryWindow(ctx, snap, project, start, count); err != nil {
				return nil, err
			}
		}
		page, err := readTaskDirectoryPage(ctx, snap, project, start, count)
		if err != nil {
			return nil, err
		}
		positions = append(positions, page...)
		start += len(page)
	}
	return positions, nil
}

// prefetchTaskDirectoryWindow starts task paths as their directory pages become available.
func prefetchTaskDirectoryWindow(ctx context.Context, snap Snapshot, project string, start, count int) error {
	var keys []string
	expected := make(map[string]int)
	for offset := 0; offset < min(count-start, taskDirectoryReadWindow); offset += taskPositionPageSize {
		key := taskDirectoryPageKey(project, start+offset)
		keys = append(keys, key)
		expected[key] = min(taskPositionPageSize, count-start-offset)
	}
	return snap.prefetchKeyPaths(ctx, keys, func(key string, body []byte) ([]string, error) {
		count, page := expected[key]
		if !page {
			return nil, nil
		}
		var positions []taskPosition
		if err := json.Unmarshal(body, &positions); err != nil || len(positions) != count {
			return nil, ErrNodeIntegrity
		}
		records := make([]string, 0, len(positions))
		for _, pos := range positions {
			if !storage.ValidRuntimeIdentifier(pos.TaskID) {
				return nil, ErrNodeIntegrity
			}
			records = append(records, taskRecordKey(project, pos.TaskID))
		}
		return records, nil
	})
}

func readTaskDirectoryPage(ctx context.Context, snap Snapshot, project string, start, count int) ([]taskPosition, error) {
	page, found, err := record[[]taskPosition](ctx, snap, taskDirectoryPageKey(project, start))
	if err != nil {
		return nil, err
	}
	if !found || len(page) != min(taskPositionPageSize, count-start) {
		return nil, ErrNodeIntegrity
	}
	return page, nil
}

func taskPositionsFromHistory(ctx context.Context, snap Snapshot, project runtimeProject) ([]taskPosition, error) {
	var positions []taskPosition
	for after := int64(0); after < project.Cursor; {
		count := min(project.Cursor-after, storage.ProjectEventPageSize)
		events, err := readProjectEvents(ctx, snap, project, after, int(count))
		if err != nil {
			return nil, err
		}
		for _, event := range events {
			switch event.Kind {
			case "task_created":
				positions = append(positions, taskPosition{TaskID: event.TaskID, Cursor: event.Cursor})
			case "plan_imported":
				taskIDs, found, err := record[[]string](ctx, snap, checklistBatchKey(project.ID, event.Cursor))
				if err != nil {
					return nil, err
				}
				if !found {
					return nil, ErrNodeIntegrity
				}
				for ordinal, id := range taskIDs {
					positions = append(positions, taskPosition{TaskID: id, Cursor: event.Cursor, Ordinal: ordinal})
				}
			case taskReorderedEvent:
				if err := replayTaskOrderEvent(ctx, project.ID, event, positions, snap.Get); err != nil {
					return nil, err
				}
			}
		}
		after += count
	}
	return positions, nil
}

func (tx *runtimeMutation) appendToTaskDirectory(ctx context.Context, before runtimeProject, positions []taskPosition) error {
	if len(positions) == 0 {
		return nil
	}
	count, indexed, err := record[int](ctx, tx.snapshot, taskDirectoryKey(before.ID))
	if err != nil {
		return err
	}
	if !indexed {
		existing, err := taskPositionsFromHistory(ctx, tx.snapshot, before)
		if err != nil {
			return err
		}
		return tx.writeTaskDirectory(before.ID, 0, append(existing, positions...))
	}
	if count < 0 || count > math.MaxInt-len(positions) {
		return ErrNodeIntegrity
	}
	start := count - count%taskPositionPageSize
	if start < count {
		tail, err := readTaskDirectoryPage(ctx, tx.snapshot, before.ID, start, count)
		if err != nil {
			return err
		}
		positions = append(tail, positions...)
	}
	return tx.writeTaskDirectory(before.ID, start, positions)
}

func (tx *runtimeMutation) writeTaskDirectory(project string, start int, positions []taskPosition) error {
	end := start + len(positions)
	for len(positions) != 0 {
		pageSize := min(taskPositionPageSize, len(positions))
		if err := tx.put(taskDirectoryPageKey(project, start), positions[:pageSize]); err != nil {
			return err
		}
		start += pageSize
		positions = positions[pageSize:]
	}
	return tx.put(taskDirectoryKey(project), end)
}

// RebuildRuntimeTaskIndex publishes a project and active lease candidates from one published root.
func (s *TenantStore) RebuildRuntimeTaskIndex(ctx context.Context, key storage.ProjectKey, credential string) error {
	if !validProject(key) {
		return runtimeFault("VALIDATION", "Supply a valid project.")
	}
	_, err := runRuntimeMutation(ctx, s, key.Tenant, func(tx *runtimeMutation) (bool, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, credential)
		if err != nil {
			return false, err
		}
		positions, err := taskPositionsFromHistory(ctx, tx.snapshot, project)
		if err != nil {
			return false, err
		}
		if err := tx.writeTaskDirectory(key.Project, 0, positions); err != nil {
			return false, err
		}
		return true, tx.rebuildLeaseBuckets(ctx, key.Project, positions)
	})
	if errors.Is(err, ErrCommitUnknown) {
		return runtimeFault("COMMIT_UNKNOWN", "Rebuild the project task and lease candidates again to reconcile the result.")
	}
	return err
}
