// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

func projectCutoverWriteback(db *sql.DB, tenant string, image *storage.CutoverImage) {
	if image.Deferred["writeback_receipts"] == 0 {
		return
	}
	image.Tables = append(image.Tables, storage.CutoverTable{
		Name: "writeback_receipts", Relation: "command_receipts",
		Columns: []string{"tenant_id", "project_id", "principal_id", "kind", "request_id", "fingerprint", "body"},
		Open: func(ctx context.Context) (storage.CutoverRows, error) {
			rows, err := db.QueryContext(ctx, `SELECT project,change_key,confirmation_id,outcome,fingerprint,file_sha256,
				request_json,task_count,recorded FROM writeback_receipts ORDER BY project,change_key,confirmation_id`)
			if err != nil {
				return nil, err
			}
			return &cutoverWritebackRows{Rows: rows, tenant: tenant}, nil
		},
	})
	delete(image.Deferred, "writeback_receipts")
}

type cutoverWritebackRows struct {
	*sql.Rows
	tenant string
}

func (r *cutoverWritebackRows) Values() ([]any, error) {
	var project, change, id, outcome, fingerprint, fileHash string
	var payload []byte
	var count int
	var recorded int64
	if err := r.Scan(&project, &change, &id, &outcome, &fingerprint, &fileHash, &payload, &count, &recorded); err != nil {
		return nil, err
	}
	var input storage.SyncInput
	if storage.SQLiteWritebackFingerprint(outcome, payload) != fingerprint || json.Unmarshal(payload, &input) != nil ||
		input.Project != project || input.Change != change || input.ConfirmationID != id || input.FileSHA256 != fileHash || len(input.Tasks) != count {
		return nil, errors.New("frozen writeback receipt does not match its original report")
	}
	access := storage.TaskWritebackAccess{ProjectKey: storage.ProjectKey{Tenant: r.tenant, Project: project}, Change: change}
	receipt := storage.TaskWritebackReceipt{Acknowledged: count, Outcome: outcome, FileSHA256: fileHash, RecordedAt: time.UnixMilli(recorded).UTC()}
	body, err := json.Marshal(storage.TaskWritebackRecord{Receipt: receipt, Report: input.WritebackReport(access, outcome), SQLiteFingerprint: true})
	if err != nil {
		return nil, err
	}
	key := access.ReceiptKey(id)
	return []any{r.tenant, key.Project, key.Principal, key.Kind, key.RequestID, fingerprint, body}, nil
}
