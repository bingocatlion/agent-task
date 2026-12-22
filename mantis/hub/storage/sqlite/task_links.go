// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

const taskLinksSchemaVersion = 64

func requireTaskLinkCutoverSupport(ctx context.Context, db cutoverReader, version int) error {
	if version < taskLinksSchemaVersion {
		return nil
	}
	var present bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM task_links)
		OR EXISTS (SELECT 1 FROM command_receipts WHERE kind IN (?,?))`, storage.CreateTaskLinkCommand, storage.DeleteTaskLinkCommand).Scan(&present)
	if err != nil {
		return err
	}
	if present {
		return errors.New("target does not yet support SQLite cross-project task links and their command receipts")
	}
	return nil
}

// ReadTaskLinkPeerPolicy resolves an explicitly presented project credential
// for the same stored Agent. The credential digest never enters a business row.
func ReadTaskLinkPeerPolicy(ctx context.Context, tx *sql.Tx, principal, anchorProject, digest, channel string, now int64) (string, string, error) {
	var project, policy string
	err := tx.QueryRowContext(ctx, `SELECT project,permission_policy FROM agent_credential_access
		WHERE agent_id=? AND project<>? AND token_hash=? AND channel IN ('both',?) AND expires>?`,
		principal, anchorProject, digest, channel, now).Scan(&project, &policy)
	return project, policy, err
}

func CreateTaskLink(ctx context.Context, tx *sql.Tx, link storage.TaskLink) (storage.TaskLinkReceipt, error) {
	var result storage.TaskLinkReceipt
	err := tx.QueryRowContext(ctx, `INSERT INTO task_links
		(id,source_project,source_task_id,target_project,target_task_id,relation,created_by,created_at)
		VALUES(?,?,?,?,?,?,?,?)
		ON CONFLICT DO NOTHING
		RETURNING id,revision`,
		link.LinkID, link.Source.Project, link.Source.TaskID, link.Target.Project, link.Target.TaskID,
		link.Relation, link.CreatedBy, link.CreatedAt.UnixMilli()).Scan(&result.LinkID, &result.Revision)
	if !errors.Is(err, sql.ErrNoRows) {
		return result, err
	}
	err = tx.QueryRowContext(ctx, `SELECT id,revision FROM task_links
		WHERE min(source_task_id,target_task_id)=min(?,?) AND max(source_task_id,target_task_id)=max(?,?)
		AND relation=? AND deleted_at IS NULL`,
		link.Source.TaskID, link.Target.TaskID, link.Source.TaskID, link.Target.TaskID, link.Relation).Scan(&result.LinkID, &result.Revision)
	return result, err
}

// DeleteTaskLink atomically removes the inspected revision from every live view.
func DeleteTaskLink(ctx context.Context, tx *sql.Tx, ref storage.TaskLinkEndpoints, id string, revision int, principal string, now int64) (storage.TaskLinkReceipt, error) {
	result := storage.TaskLinkReceipt{LinkID: id}
	err := tx.QueryRowContext(ctx, `UPDATE task_links SET deleted_at=?,deleted_by=?,revision=revision+1
		WHERE id=? AND source_project=? AND source_task_id=? AND target_project=? AND target_task_id=?
		AND revision=? AND deleted_at IS NULL RETURNING revision`,
		now, principal, id, ref.Source.Project, ref.Source.TaskID, ref.Target.Project, ref.Target.TaskID, revision).Scan(&result.Revision)
	if !errors.Is(err, sql.ErrNoRows) {
		return result, err
	}
	err = tx.QueryRowContext(ctx, `SELECT revision FROM task_links
		WHERE id=? AND source_project=? AND source_task_id=? AND target_project=? AND target_task_id=?`,
		id, ref.Source.Project, ref.Source.TaskID, ref.Target.Project, ref.Target.TaskID).Scan(&result.Revision)
	if err == nil {
		err = &storage.TaskClaimError{Code: "VERSION_CONFLICT", Message: "The task link changed or was already deleted."}
	}
	return storage.TaskLinkReceipt{}, err
}

type TaskLinkQuery struct {
	storage.TaskLinkQuery
	Owner                    bool
	PeerProject, PeerTaskIDs string
}

func ListTaskLinks(ctx context.Context, tx *sql.Tx, in TaskLinkQuery) ([]storage.TaskLink, error) {
	rows, err := tx.QueryContext(ctx, `WITH visible AS (
		SELECT l.*, CASE WHEN source_project=:project THEN target_project ELSE source_project END AS peer_project,
			CASE WHEN source_project=:project THEN target_task_id ELSE source_task_id END AS peer_task_id
		FROM task_links l WHERE l.deleted_at IS NULL AND (
			(source_project=:project AND (:task='' OR source_task_id=:task)) OR
			(target_project=:project AND (:task='' OR target_task_id=:task)))
		AND (:id='' OR id=:id)
		AND (:before_id='' OR (created_at,id)<(:before_at,:before_id))
	) SELECT id,revision,source_project,source_task_id,target_project,target_task_id,relation,created_by,created_at
	FROM visible WHERE :owner OR (peer_project=:peer_project AND
		(:peer_ids='' OR peer_task_id IN (SELECT value FROM json_each(NULLIF(:peer_ids,'')))))
	ORDER BY created_at DESC,id DESC LIMIT :limit`,
		sql.Named("project", in.Anchor.Project), sql.Named("task", in.Anchor.TaskID), sql.Named("id", in.LinkID),
		sql.Named("before_id", in.BeforeID), sql.Named("before_at", in.BeforeAt),
		sql.Named("owner", in.Owner), sql.Named("peer_project", in.PeerProject), sql.Named("peer_ids", in.PeerTaskIDs), sql.Named("limit", in.Limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []storage.TaskLink{}
	for rows.Next() {
		var link storage.TaskLink
		var created int64
		err := rows.Scan(&link.LinkID, &link.Revision, &link.Source.Project, &link.Source.TaskID, &link.Target.Project, &link.Target.TaskID,
			&link.Relation, &link.CreatedBy, &created)
		if err != nil {
			return nil, err
		}
		link.CreatedAt = time.UnixMilli(created).UTC()
		items = append(items, link)
	}
	return items, rows.Err()
}
