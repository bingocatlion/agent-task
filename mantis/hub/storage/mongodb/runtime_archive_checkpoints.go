// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"reflect"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) projectCheckpoints(ctx context.Context) ([]storage.RuntimeArchiveCheckpoint, error) {
	counts := make(map[taskID]int64)
	history := make([]storage.RuntimeArchiveCheckpoint, 0, len(rows.checkpoints))
	for id, row := range rows.checkpoints {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		task, found := rows.tasks[id.Task]
		head := task.Value.Checkpoint
		_, knownAuthor := rows.agents[agentID{Tenant: rows.tenant, Actor: row.Author}]
		if !found || head == nil || id.Version < 1 || id.Version > head.Version || !knownAuthor || row.SavedAt.IsZero() {
			return nil, errors.New("MongoDB archive has an unbound or invalid checkpoint version")
		}
		checkpoint := storage.TaskCheckpoint{Version: id.Version, Author: row.Author, Snapshot: row.Snapshot, SavedAt: row.SavedAt.UTC()}
		if id.Version == head.Version && (head.Author != checkpoint.Author || !head.SavedAt.Equal(checkpoint.SavedAt) ||
			!reflect.DeepEqual(head.Snapshot, checkpoint.Snapshot)) {
			return nil, errors.New("MongoDB archive latest checkpoint differs from its history")
		}
		counts[id.Task]++
		history = append(history, storage.RuntimeArchiveCheckpoint{Project: id.Task.Scope.Project, TaskID: id.Task.Task, Checkpoint: checkpoint})
	}
	for id, task := range rows.tasks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Compound IDs are unique and each version is within the task's bounds.
		// The count therefore proves that no version was skipped.
		if head := task.Value.Checkpoint; head != nil && (head.Version < 1 || counts[id] != head.Version) {
			return nil, errors.New("MongoDB archive checkpoint history is incomplete")
		}
	}
	slices.SortFunc(history, func(a, b storage.RuntimeArchiveCheckpoint) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.TaskID, b.TaskID), cmp.Compare(a.Checkpoint.Version, b.Checkpoint.Version))
	})
	return history, nil
}
