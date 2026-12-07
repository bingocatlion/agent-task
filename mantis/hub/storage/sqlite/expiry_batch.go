// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
)

// markExpiryBatch stores a single witness on a newly inserted event. Inline
// expiry during claim uses the claim's own receipt.
func markExpiryBatch(ctx context.Context, tx *sql.Tx, events sql.Result, batch string) error {
	if batch == "" {
		return nil
	}
	count, err := events.RowsAffected()
	if err != nil || count == 0 {
		return err
	}
	cursor, err := events.LastInsertId()
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE events SET expiry_batch=? WHERE cursor=?", batch, cursor)
	return err
}

// ExpiryBatchCommitted reads the internal witness without performing a mutation.
func ExpiryBatchCommitted(ctx context.Context, tx *sql.Tx, batch string) (bool, error) {
	var found bool
	err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM events WHERE expiry_batch=?)", batch).Scan(&found)
	return found, err
}

// AppendRegistrationExpiry records the registration event and an optional batch witness.
func AppendRegistrationExpiry(ctx context.Context, tx *sql.Tx, item ExpiredRegistration, at int64, batch string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO events(project,actor,kind,status,created,expiry_batch)
		VALUES(?,?,'registration_expired','expired',?,NULLIF(?,''))`, item.Project, item.ID, at, batch)
	return err
}
