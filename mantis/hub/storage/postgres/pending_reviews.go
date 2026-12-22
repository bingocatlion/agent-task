// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (p *taskStore) PendingReviews(ctx context.Context, in storage.PendingTaskReviewQuery) ([]storage.PendingTaskReview, error) {
	if !validProjectKey(in.ProjectKey) || !in.ValidPage() {
		return nil, claimFault("VALIDATION", "Supply a valid project and pending review page.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	var out []storage.PendingTaskReview
	err := taskCommandWithIsolation(ctx, p.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, _, err := projectSnapshotActor(ctx, tx, in.ProjectKey, in.Credential)
		if err != nil {
			return err
		}
		if actor.ID != in.Principal {
			return claimFault("UNAUTHORIZED", "The credential no longer identifies this reviewer.")
		}
		if _, err := scanProjectSnapshotCursor(tx.QueryRow(ctx, projectSnapshotCursorSQL, in.Tenant, in.Project)); err != nil {
			return err
		}
		if !actor.Owner && !actor.Reviewer {
			out = nil
			return nil
		}
		if _, _, err := lockReviewAuthority(ctx, tx, in.ProjectKey, in.Credential, false); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id,title,submission_revision FROM mantis.tasks
			WHERE tenant_id=$1 AND project_id=$2 AND status='review' AND submitted_by<>'' AND submitted_by<>$3
			AND submission_revision>0 AND id COLLATE "C">$4 ORDER BY id COLLATE "C" LIMIT $5`,
			in.Tenant, in.Project, actor.ID, in.AfterTask, in.PageSize+1)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.PendingTaskReview, error) {
			entry := storage.PendingTaskReview{Project: in.Project}
			err := row.Scan(&entry.TaskID, &entry.Title, &entry.Revision)
			return entry, err
		})
		return err
	})
	return out, err
}
