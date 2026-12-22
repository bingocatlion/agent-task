// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const taskLinkColumns = `id,revision,source_project_id,source_task_id,target_project_id,target_task_id,relation,created_by,created_at`

const taskLinkOrder = ` ORDER BY created_at DESC,id COLLATE "C" DESC LIMIT @limit`

func runtimeTaskLinkListQuery(in storage.TaskLinkQuery, owner, restrictedPeer bool) string {
	// These are release-owned columns. The query shape keeps task/project,
	// peer and continuation predicates separate so PostgreSQL can seek using
	// both the task and activity indexes after a statement becomes generic.
	lane := func(project, task, peerProject, peerTask string) string {
		query := `SELECT ` + taskLinkColumns + ` FROM mantis.task_links WHERE tenant_id=@tenant AND ` +
			project + `=@project AND deleted_at IS NULL`
		if in.Anchor.TaskID != "" {
			query += ` AND ` + task + `=@task`
		}
		if !owner {
			query += ` AND ` + peerProject + `=@peer_project`
			if restrictedPeer {
				query += ` AND ` + peerTask + `=ANY(@peer_tasks::text[])`
			}
		}
		if in.LinkID != "" {
			query += ` AND id=@link_id`
		}
		if in.BeforeID != "" {
			query += ` AND (created_at,id COLLATE "C")<(@before,@before_id)`
		}
		return query + taskLinkOrder
	}
	source := lane("source_project_id", "source_task_id", "target_project_id", "target_task_id")
	target := lane("target_project_id", "target_task_id", "source_project_id", "source_task_id")
	return `SELECT ` + taskLinkColumns + ` FROM ((` + source + `) UNION ALL (` + target + `)) visible` + taskLinkOrder
}

func (s *Schema) ListRuntimeTaskLinks(ctx context.Context, in storage.RuntimeTaskLinkRead) ([]storage.TaskLink, error) {
	key := storage.ProjectKey{Tenant: in.Tenant, Project: in.Anchor.Project}
	before := time.UnixMilli(in.BeforeAt).UTC()
	if !validProjectKey(key) || (in.Anchor.TaskID != "" && !identifier.MatchString(in.Anchor.TaskID)) ||
		(in.LinkID != "" && (!identifier.MatchString(in.LinkID) || in.BeforeID != "" || in.Anchor.TaskID == "")) ||
		(in.BeforeID != "" && (!identifier.MatchString(in.BeforeID) || before.Year() < 1 || before.Year() > 9999)) ||
		in.Limit < 2 || in.Limit > 51 {
		return nil, claimFault("VALIDATION", "Supply a valid task link scope and cursor.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	if in.Anchor.TaskID != "" {
		ctx = storage.WithTaskCredentialOperation(ctx, in.Anchor.Project, in.Anchor.TaskID, storage.CredentialTaskRead)
	}
	items := []storage.TaskLink{}
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, expires, err := authorizedRuntimeReader(ctx, tx, key, in.Credential)
		if err != nil {
			return err
		}
		if _, _, err := lockRuntimeReadProject(ctx, tx, key, expires); err != nil {
			return err
		}
		if in.Anchor.TaskID != "" {
			if err := requireRuntimeTaskLinkTask(ctx, tx, in.Tenant, in.Anchor, false); err != nil {
				return err
			}
		}
		var peer runtimeTaskLinkPeer
		var allowed []string
		if !actor.Owner {
			peer, err = lockRuntimeTaskLinkPeer(ctx, tx, key.Tenant, actor.ID, key.Project, in.PeerCredentialDigest)
			if err != nil || peer.project == "" {
				items = []storage.TaskLink{}
				return err
			}
			allowed, err = storage.TaskLinkReadIDs(ctx, peer.policy)
			if err != nil {
				return err
			}
		}
		rows, err := tx.Query(ctx, runtimeTaskLinkListQuery(in.TaskLinkQuery, actor.Owner, allowed != nil), pgx.NamedArgs{
			"tenant": key.Tenant, "project": key.Project, "task": in.Anchor.TaskID, "link_id": in.LinkID, "before_id": in.BeforeID,
			"before": before, "limit": in.Limit, "peer_project": peer.project, "peer_tasks": allowed,
		})
		if err != nil {
			return err
		}
		items, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.TaskLink, error) {
			var link storage.TaskLink
			err := row.Scan(&link.LinkID, &link.Revision, &link.Source.Project, &link.Source.TaskID, &link.Target.Project,
				&link.Target.TaskID, &link.Relation, &link.CreatedBy, &link.CreatedAt)
			link.CreatedAt = link.CreatedAt.UTC()
			return link, err
		})
		if err != nil {
			return err
		}
		now, err := runtimeTaskLinkClock(ctx, tx, expires)
		if !actor.Owner && !peer.expires.After(now) {
			items = []storage.TaskLink{}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return items, nil
}
