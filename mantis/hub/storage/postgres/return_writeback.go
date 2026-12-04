// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const returnWritebackPredicate = `principal_id='@project' AND kind LIKE 'writeback:%'`

func returnWritebackTable(tx pgx.Tx, tenant string) storage.CutoverTable {
	return storage.CutoverTable{Name: "writeback_receipts", Relation: "writeback_receipts",
		Columns: []string{"project", "change_key", "confirmation_id", "outcome", "fingerprint", "file_sha256", "request_json", "task_count", "recorded"},
		Open: func(ctx context.Context) (storage.CutoverRows, error) {
			rows, err := tx.Query(ctx, `SELECT project_id,kind,request_id,fingerprint,body FROM mantis.command_receipts
				WHERE tenant_id=$1 AND `+returnWritebackPredicate+` ORDER BY project_id,kind,request_id`, tenant)
			if err != nil {
				return nil, cutoverDatabaseError(err)
			}
			return returnWritebackRows{returnRows{rows}, tenant}, nil
		}}
}

type returnWritebackRows struct {
	returnRows
	tenant string
}

func (r returnWritebackRows) Values() ([]any, error) {
	var project, kind, id, fingerprint string
	var body []byte
	if err := r.Scan(&project, &kind, &id, &fingerprint, &body); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	var record storage.TaskWritebackRecord
	if err := json.Unmarshal(body, &record); err != nil {
		return nil, errors.New("invalid frozen PostgreSQL writeback receipt")
	}
	report, receipt := record.Report, record.Receipt
	key := report.ReceiptKey(report.ConfirmationID)
	if report.Tenant != r.tenant || key.Project != project || key.Kind != kind || key.RequestID != id ||
		receipt.Outcome != report.Outcome || receipt.Acknowledged != len(report.Tasks) || receipt.FileSHA256 != report.FileSHA256 ||
		receipt.RecordedAt.IsZero() || storage.ValidateTaskWritebackReport(report) != nil {
		return nil, errors.New("frozen PostgreSQL writeback receipt coordinates do not match their report")
	}
	input, err := json.Marshal(report.SyncInput())
	if err != nil {
		return nil, err
	}
	sqliteFingerprint := storage.SQLiteWritebackFingerprint(receipt.Outcome, input)
	expected := sqliteFingerprint
	if !record.SQLiteFingerprint {
		native, err := json.Marshal(report)
		if err != nil {
			return nil, err
		}
		expected = credentialDigest(string(native))
	}
	if fingerprint != expected {
		return nil, errors.New("frozen PostgreSQL writeback receipt fingerprint does not match its report")
	}
	return []any{project, report.Change, id, receipt.Outcome, sqliteFingerprint, receipt.FileSHA256, string(input), receipt.Acknowledged, receipt.RecordedAt}, nil
}
