// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func readLatestCheckpointVersion(ctx context.Context, tx pgx.Tx, in storage.TaskAccess) (*storage.TaskCheckpoint, error) {
	var out storage.TaskCheckpoint
	var payload []byte
	err := tx.QueryRow(ctx, `SELECT version,author_id,payload,saved_at FROM mantis.task_checkpoint_versions
		WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 ORDER BY version DESC LIMIT 1`,
		in.Tenant, in.Project, in.TaskID).Scan(&out.Version, &out.Author, &payload, &out.SavedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out.SavedAt = out.SavedAt.UTC()
	if err := json.Unmarshal(payload, &out.Snapshot); err != nil {
		return nil, err
	}
	return &out, nil
}

func (s *Schema) ReadRuntimeLatestCheckpoint(ctx context.Context, in storage.TaskAccess) (storage.TaskCheckpoint, error) {
	var out storage.TaskCheckpoint
	if err := validateTaskAccess(in); err != nil {
		return out, err
	}
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := runtimeReadAccess(ctx, tx, in.ProjectKey, in.Credential); err != nil {
			return err
		}
		cp, err := readLatestCheckpointVersion(ctx, tx, in)
		if err != nil {
			return err
		}
		if cp == nil {
			return claimFault("NOT_FOUND", "Task has no saved snapshot.")
		}
		out = *cp
		return nil
	})
	return out, err
}

func (s *Schema) ListRuntimeCheckpointHistory(ctx context.Context, in storage.TaskAccess, beforeVersion int64, limit int) ([]storage.TaskCheckpointSummary, error) {
	if err := validateTaskAccess(in); err != nil {
		return nil, err
	}
	if beforeVersion < 0 || limit < 1 || limit > 101 {
		return nil, claimFault("VALIDATION", "Supply a valid snapshot cursor and page size.")
	}
	var out []storage.TaskCheckpointSummary
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := runtimeReadAccess(ctx, tx, in.ProjectKey, in.Credential); err != nil {
			return err
		}
		var exists bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3)`,
			in.Tenant, in.Project, in.TaskID).Scan(&exists)
		if err != nil {
			return err
		}
		if !exists {
			return claimFault("NOT_FOUND", "Task not found.")
		}
		rows, err := tx.Query(ctx, `SELECT version,author_id,saved_at,COALESCE(payload->>'branch',''),COALESCE(payload->>'commit','')
			FROM mantis.task_checkpoint_versions WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND ($4::bigint=0 OR version<$4)
			ORDER BY version DESC LIMIT $5`, in.Tenant, in.Project, in.TaskID, beforeVersion, limit)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[storage.TaskCheckpointSummary])
		return err
	})
	return out, err
}
