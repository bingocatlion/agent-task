// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func ReadPendingKnowledgeRetention(ctx context.Context, tx *sql.Tx, project string) (storage.Receipt, bool, error) {
	return Receipts(tx).Find(ctx, storage.PendingKnowledgeRetentionKey(project))
}

func SavePendingKnowledgeRetention(ctx context.Context, tx *sql.Tx, project string, receipt storage.Receipt) error {
	return Receipts(tx).Save(ctx, storage.PendingKnowledgeRetentionKey(project), receipt)
}

func ClearPendingKnowledgeRetention(ctx context.Context, tx *sql.Tx, project string) error {
	key := storage.PendingKnowledgeRetentionKey(project)
	row, err := tx.ExecContext(ctx, `DELETE FROM command_receipts WHERE project=? AND principal=? AND kind=? AND request_id=?`,
		key.Project, key.Principal, key.Kind, key.RequestID)
	if err != nil {
		return err
	}
	count, err := row.RowsAffected()
	if err == nil && count != 1 {
		return errors.New("pending knowledge retention batch disappeared")
	}
	return err
}

func HasPendingKnowledgeRetention(ctx context.Context, db rowReader) (bool, error) {
	var pending bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM command_receipts WHERE kind=?)`, storage.PendingKnowledgeRetentionKind).Scan(&pending)
	return pending, err
}
