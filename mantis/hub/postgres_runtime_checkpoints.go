// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

func runtimeSnapshotRecord(task string, checkpoint storage.TaskCheckpoint) TaskSnapshotRecord {
	return TaskSnapshotRecord{TaskID: task, Version: checkpoint.Version, Author: checkpoint.Author, SavedAt: checkpoint.SavedAt,
		Snapshot: safeContextSnapshot(checkpoint.Snapshot)}
}

func (s *PostgresRuntime) latestTaskSnapshot(ctx context.Context, actor Actor, in taskInput) (TaskSnapshotRecord, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return TaskSnapshotRecord{}, err
	}
	checkpoint, err := s.schema.ReadRuntimeLatestCheckpoint(ctx, s.taskAccess(actor, in.Project, in.TaskID))
	if err != nil {
		return TaskSnapshotRecord{}, err
	}
	return runtimeSnapshotRecord(in.TaskID, checkpoint), nil
}

func (s *PostgresRuntime) listTaskSnapshots(ctx context.Context, actor Actor, in taskSnapshotQuery) (TaskSnapshotPage, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return TaskSnapshotPage{}, err
	}
	if err := in.normalize(); err != nil {
		return TaskSnapshotPage{}, err
	}
	rows, err := s.schema.ListRuntimeCheckpointHistory(ctx, s.taskAccess(actor, in.Project, in.TaskID), in.BeforeVersion, in.Limit+1)
	if err != nil {
		return TaskSnapshotPage{}, err
	}
	out := TaskSnapshotPage{Items: make([]TaskSnapshotSummary, 0, min(len(rows), in.Limit))}
	if len(rows) > in.Limit {
		rows = rows[:in.Limit]
		out.NextBeforeVersion = rows[len(rows)-1].Version
	}
	for _, row := range rows {
		out.Items = append(out.Items, TaskSnapshotSummary{TaskID: in.TaskID, Version: row.Version, Author: row.Author, SavedAt: row.SavedAt.UTC(),
			Branch: boundedContextText(row.Branch, 512), Commit: boundedContextText(row.Commit, 512)})
	}
	return out, nil
}
