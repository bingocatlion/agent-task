// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func copyCutoverProjections(ctx context.Context, tx pgx.Tx, tenant string, tables []storage.CutoverTable,
	copied map[string]int64, augment bool) (bool, error) {
	touched := make(map[string]bool)
	for _, table := range tables {
		if _, exists := copied[table.Name]; exists {
			continue
		}
		if err := importCutoverProjection(ctx, tx, table, copied, augment); err != nil {
			return false, fmt.Errorf("copy %s: %w", table.Name, cutoverDatabaseError(err))
		}
		touched[table.Name] = true
	}
	if touched["imported_task_notes"] && copied["imported_task_notes"] > 0 {
		if err := reserveImportedNoteIDs(ctx, tx, tenant, augment); err != nil {
			return false, err
		}
	}
	if touched["task_checkpoints"] {
		if err := verifyImportedCheckpointHistory(ctx, tx, tenant); err != nil {
			return false, err
		}
	}
	if augment && touched[mongoProvenanceBatch] {
		if err := restoreMongoReworkPreferences(ctx, tx, tenant); err != nil {
			return false, err
		}
	}
	return len(touched) > 0, nil
}

const stagedWriteFence = "mantis_staged_write_fence"

func toggleCutoverTrigger(ctx context.Context, tx pgx.Tx, table, trigger string, enable bool) error {
	action := " DISABLE TRIGGER "
	if enable {
		action = " ENABLE TRIGGER "
	}
	_, err := tx.Exec(ctx, "ALTER TABLE "+pgx.Identifier{"mantis", table}.Sanitize()+action+pgx.Identifier{trigger}.Sanitize())
	return err
}

func importCutoverProjection(ctx context.Context, tx pgx.Tx, table storage.CutoverTable, copied map[string]int64, augment bool) error {
	var triggers []string
	if augment {
		triggers = append(triggers, stagedWriteFence)
	}
	if table.Name == "task_checkpoints" {
		triggers = append(triggers, "task_checkpoint_history")
	}
	for _, trigger := range triggers {
		if err := toggleCutoverTrigger(ctx, tx, table.Relation, trigger, false); err != nil {
			return err
		}
	}
	count, err := copyCutoverTable(ctx, tx, table)
	if err != nil {
		return err
	}
	for _, trigger := range triggers {
		if err := toggleCutoverTrigger(ctx, tx, table.Relation, trigger, true); err != nil {
			return err
		}
	}
	copied[table.Name] = count
	return nil
}

func reserveImportedNoteIDs(ctx context.Context, tx pgx.Tx, tenant string, augment bool) error {
	if augment {
		if err := toggleCutoverTrigger(ctx, tx, "projects", stagedWriteFence, false); err != nil {
			return err
		}
	}
	// Future PostgreSQL notes use their event cursor as the public ID. Keep
	// existing event positions and advance only if an imported note needs it.
	_, err := tx.Exec(ctx, `UPDATE mantis.projects p SET event_cursor=n.maximum FROM (
		SELECT project_id,MAX(note_id) AS maximum FROM mantis.imported_task_notes WHERE tenant_id=$1 GROUP BY project_id
		) n WHERE p.tenant_id=$1 AND p.id=n.project_id AND p.event_cursor<n.maximum`, tenant)
	if err == nil && augment {
		err = toggleCutoverTrigger(ctx, tx, "projects", stagedWriteFence, true)
	}
	return err
}

func verifyImportedCheckpointHistory(ctx context.Context, tx pgx.Tx, tenant string) error {
	var consistent bool
	err := tx.QueryRow(ctx, `WITH latest AS (
		SELECT DISTINCT ON (project_id,task_id) project_id,task_id,author_id,payload,saved_at FROM mantis.task_checkpoint_versions
		WHERE tenant_id=$1 ORDER BY project_id,task_id,version DESC
	), current AS (
		SELECT project_id,task_id,author_id,payload,saved_at FROM mantis.task_checkpoints WHERE tenant_id=$1
	) SELECT NOT EXISTS(SELECT 1 FROM latest l FULL JOIN current c USING (project_id,task_id)
		WHERE (l.author_id,l.payload,l.saved_at) IS DISTINCT FROM (c.author_id,c.payload,c.saved_at))`, tenant).Scan(&consistent)
	if err == nil && !consistent {
		err = errors.New("the latest imported checkpoint does not match its saved history")
	}
	return err
}

func findCutoverReview(ctx context.Context, tx pgx.Tx, in storage.TaskReview, actor reviewActor) (storage.TaskReviewResult, bool, error) {
	var out storage.TaskReviewResult
	principal := actor.id
	if actor.owner {
		principal = "owner"
	}
	var taskID, fingerprint string
	var body []byte
	err := tx.QueryRow(ctx, `SELECT task_id,fingerprint,body FROM mantis.cutover_review_receipts
		WHERE tenant_id=$1 AND project_id=$2 AND principal_id=$3 AND request_id=$4`,
		in.Tenant, in.Project, principal, in.RequestID).Scan(&taskID, &fingerprint, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	revision := int(in.Revision)
	payload, err := json.Marshal(storage.ReviewRequest{Project: in.Project, TaskID: in.TaskID, Verdict: in.Verdict, Note: in.Note,
		ExpectedRevision: &revision, RequestID: in.RequestID})
	if err != nil {
		return out, false, err
	}
	if taskID != in.TaskID || fingerprint != credentialDigest(string(payload)) {
		return out, true, claimFault("CONFLICT", "Request ID was used for a different review.")
	}
	var original struct {
		Status  string `json:"status"`
		Version int64  `json:"version"`
	}
	if err := json.Unmarshal(body, &original); err != nil {
		return out, true, err
	}
	out = storage.TaskReviewResult{TaskID: taskID, Revision: in.Revision, Status: original.Status, Version: original.Version, ImportedResponse: body}
	return out, true, nil
}
