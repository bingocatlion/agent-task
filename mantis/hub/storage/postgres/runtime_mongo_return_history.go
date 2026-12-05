// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func readMongoReturnHistory(ctx context.Context, tx pgx.Tx, tenant string) (storage.MongoReturnHistory, error) {
	var out storage.MongoReturnHistory
	var err error
	out.Notes, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,task_id,note_id,author,kind,body,created_at
		FROM mantis.task_note_timeline WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",task_id COLLATE "C",note_id`,
		func(row pgx.CollectableRow) (storage.MongoReturnNote, error) {
			var note storage.MongoReturnNote
			data := &note.Note
			err := row.Scan(&note.Project, &note.TaskID, &data.ID, &data.Author, &data.Kind, &data.Body, &data.Created)
			data.Created = data.Created.UTC()
			return note, err
		})
	if err != nil {
		return out, err
	}
	out.Versions, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,task_id,version,author_id,payload,saved_at
		FROM mantis.task_checkpoint_versions WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",task_id COLLATE "C",version`,
		decodeMongoReturnCheckpoint)
	if err != nil {
		return out, err
	}
	out.Current, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT c.project_id,c.task_id,COALESCE(v.version,0),c.author_id,c.payload,c.saved_at
		FROM mantis.task_checkpoints c LEFT JOIN LATERAL (
			SELECT version FROM mantis.task_checkpoint_versions v WHERE (v.tenant_id,v.project_id,v.task_id)=(c.tenant_id,c.project_id,c.task_id)
			ORDER BY version DESC LIMIT 1
		) v ON true WHERE c.tenant_id=$1 ORDER BY c.project_id COLLATE "C",c.task_id COLLATE "C"`, decodeMongoReturnCheckpoint)
	return out, err
}

func decodeMongoReturnCheckpoint(row pgx.CollectableRow) (storage.RuntimeArchiveCheckpoint, error) {
	var out storage.RuntimeArchiveCheckpoint
	var payload []byte
	checkpoint := &out.Checkpoint
	err := row.Scan(&out.Project, &out.TaskID, &checkpoint.Version, &checkpoint.Author, &payload, &checkpoint.SavedAt)
	if err != nil {
		return out, err
	}
	checkpoint.SavedAt = checkpoint.SavedAt.UTC()
	err = json.Unmarshal(payload, &checkpoint.Snapshot)
	return out, err
}
