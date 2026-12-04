// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const mongoProvenanceBatch = "mongo_task_credential_provenance"

func mongoStageProvenance(image storage.RuntimeArchive) (mongoStageProjection, error) {
	if len(image.History.Submissions) == 0 && len(image.Preferences) == 0 {
		return mongoStageProjection{}, nil
	}
	// MongoDB submissions always retain the original credential digest. Each
	// rework window has its own row linked to the same submitted revision.
	for _, item := range image.History.Submissions {
		if item.CredentialDigest == "" {
			return mongoStageProjection{}, errors.New("MongoDB submission has no original credential")
		}
	}
	for _, item := range image.Preferences {
		if item.CredentialDigest == "" {
			return mongoStageProjection{}, errors.New("MongoDB rework preference has no original credential")
		}
	}
	table, err := runtimeStageCredentialProvenance(image)
	if err != nil {
		return mongoStageProjection{}, err
	}
	table.Name = mongoProvenanceBatch
	submissions, rework := int64(len(image.History.Submissions)), int64(len(image.Preferences))
	return mongoStageProjection{batches: []mongoStageBatch{{table, submissions + rework}}, oldDeferred: map[string]int64{
		"submissions.credential_provenance": submissions, "tasks.preference": rework,
	}}, nil
}

// restoreMongoReworkPreferences fills only slots left blank by an older
// stage. Its imported provenance fixes the source task, revision and deadline.
func restoreMongoReworkPreferences(ctx context.Context, tx pgx.Tx, tenant string) error {
	var expected int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM mantis.scylla_task_credential_provenance
		WHERE tenant_id=$1 AND kind='rework'`, tenant).Scan(&expected); err != nil || expected == 0 {
		return err
	}
	if err := toggleCutoverTrigger(ctx, tx, "tasks", stagedWriteFence, false); err != nil {
		return err
	}
	updated, err := tx.Exec(ctx, `UPDATE mantis.tasks t SET preferred_agent_id=a.agent_id, preferred_until=p.valid_until
		FROM mantis.scylla_task_credential_provenance p
		JOIN mantis.agent_tokens a ON (a.tenant_id,a.token_id)=(p.tenant_id,p.token_id)
		WHERE (t.tenant_id,t.project_id,t.id,t.submission_revision)=(p.tenant_id,p.project_id,p.task_id,p.submission_revision)
		AND p.tenant_id=$1 AND p.kind='rework' AND t.submitted_by=a.agent_id AND t.status IN ('todo','blocked')
		AND t.preferred_agent_id IS NULL AND t.preferred_until IS NULL`, tenant)
	if err != nil {
		return err
	}
	if updated.RowsAffected() != expected {
		return errors.New("MongoDB rework preferences do not match the previously staged tasks")
	}
	return toggleCutoverTrigger(ctx, tx, "tasks", stagedWriteFence, true)
}
