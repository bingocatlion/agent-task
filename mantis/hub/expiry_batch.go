// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"

	"mantis.local/mantis/hub/storage/sqlite"
)

// runSQLiteExpiryBatch confirms the exact committed batch using its internal
// event witness. The trusted worker never reruns the mutation during readback.
func (s *Store) runSQLiteExpiryBatch(ctx context.Context, expire func(*sql.Tx, string) (int64, error)) (int64, error) {
	batch := randomID("expiry_")
	var planned int64
	out, err := commandTx(ctx, s.db, batch, func(tx *sql.Tx) (int64, error) {
		var err error
		planned, err = expire(tx, batch)
		return planned, err
	})
	return recoverSQLiteCommandReceipt(ctx, s.db, batch, out, err, func(tx *sql.Tx, unknown error) (int64, error) {
		if planned == 0 {
			return 0, unknown
		}
		found, err := sqlite.ExpiryBatchCommitted(ctx, tx, batch)
		if err != nil {
			return 0, err
		}
		if !found {
			return 0, unknown
		}
		return planned, nil
	})
}
