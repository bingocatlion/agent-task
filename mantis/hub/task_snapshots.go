// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage/sqlite"
)

type TaskSnapshotRecord struct {
	TaskID   string    `json:"task_id"`
	Version  int64     `json:"version"`
	Author   string    `json:"author"`
	SavedAt  time.Time `json:"saved_at"`
	Snapshot Snapshot  `json:"snapshot"`
}

type taskSnapshotQuery struct {
	taskInput
	Limit         int   `json:"limit,omitempty"`
	BeforeVersion int64 `json:"before_version,omitempty"`
}

type TaskSnapshotSummary struct {
	TaskID  string    `json:"task_id"`
	Version int64     `json:"version"`
	Author  string    `json:"author"`
	SavedAt time.Time `json:"saved_at"`
	Branch  string    `json:"branch,omitempty"`
	Commit  string    `json:"commit,omitempty"`
}

type TaskSnapshotPage struct {
	Items             []TaskSnapshotSummary `json:"items"`
	NextBeforeVersion int64                 `json:"next_before_version,omitempty"`
}

func taskSnapshotInTx(ctx context.Context, tx *sql.Tx, taskID string) (TaskSnapshotRecord, error) {
	row, err := sqlite.ReadLatestTaskCheckpoint(ctx, tx, taskID)
	if errors.Is(err, sql.ErrNoRows) {
		return TaskSnapshotRecord{}, fault("NOT_FOUND", "Task has no saved snapshot.")
	}
	if err != nil {
		return TaskSnapshotRecord{}, err
	}
	return TaskSnapshotRecord{TaskID: taskID, Version: row.Version, Author: row.Author, SavedAt: row.SavedAt, Snapshot: row.Snapshot}, nil
}

func (s *Store) latestTaskSnapshot(ctx context.Context, actor Actor, in taskInput) (TaskSnapshotRecord, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return TaskSnapshotRecord{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (TaskSnapshotRecord, error) {
		if err := s.allowTaskContext(ctx, tx, actor, in); err != nil {
			return TaskSnapshotRecord{}, err
		}
		out, err := taskSnapshotInTx(ctx, tx, in.TaskID)
		out.Snapshot = safeContextSnapshot(out.Snapshot)
		return out, err
	})
}

func (s *Store) listTaskSnapshots(ctx context.Context, actor Actor, in taskSnapshotQuery) (TaskSnapshotPage, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return TaskSnapshotPage{}, err
	}
	if err := in.normalize(); err != nil {
		return TaskSnapshotPage{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (TaskSnapshotPage, error) {
		if err := s.allowTaskContext(ctx, tx, actor, in.taskInput); err != nil {
			return TaskSnapshotPage{}, err
		}
		return snapshotSummaryPage(ctx, tx, in)
	})
}

func (in *taskSnapshotQuery) normalize() error {
	if in.Limit < 0 || in.Limit > 100 || in.BeforeVersion < 0 {
		return fault("VALIDATION", "Use a nonnegative cursor and up to 100 snapshots.")
	}
	if in.Limit == 0 {
		in.Limit = 20
	}
	return nil
}

func (s *Store) allowTaskContext(ctx context.Context, tx *sql.Tx, actor Actor, in taskInput) error {
	if !validID(in.TaskID) {
		return fault("VALIDATION", "A valid task identifier is required.")
	}
	if !actor.Owner {
		if err := requireActive(ctx, tx, actor, s.now().UnixMilli()); err != nil {
			return err
		}
	}
	err := sqlite.CheckTaskExists(ctx, tx, in.Project, in.TaskID)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("NOT_FOUND", "Task not found.")
	}
	return err
}

func snapshotSummaryPage(ctx context.Context, tx *sql.Tx, in taskSnapshotQuery) (TaskSnapshotPage, error) {
	rows, err := sqlite.ListTaskCheckpointSummaries(ctx, tx, in.TaskID, in.BeforeVersion, in.Limit+1)
	if err != nil {
		return TaskSnapshotPage{}, err
	}
	page := TaskSnapshotPage{Items: make([]TaskSnapshotSummary, 0, min(len(rows), in.Limit))}
	if len(rows) > in.Limit {
		rows = rows[:in.Limit]
		page.NextBeforeVersion = rows[len(rows)-1].Version
	}
	for _, row := range rows {
		page.Items = append(page.Items, TaskSnapshotSummary{TaskID: in.TaskID, Version: row.Version, Author: row.Author, SavedAt: row.SavedAt,
			Branch: boundedContextText(row.Branch, 512), Commit: boundedContextText(row.Commit, 512)})
	}
	return page, nil
}
