// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// runKeyedRuleCatalogCommand rechecks the command's current authority before
// using catalog or legacy rule receipts. Receipt lookup precedes any mutation.
func runKeyedRuleCatalogCommand[T any](ctx context.Context, db *sql.DB, requestID string,
	record func(*sql.Tx, storage.RuleCatalogReceiptWriter) (T, error),
) (T, error) {
	result, err := commandTx(ctx, db, requestID, func(tx *sql.Tx) (T, error) {
		return record(tx, sqlite.RuleCatalogReceipts{Tx: tx})
	})
	return recoverSQLiteCommandReceipt(ctx, db, requestID, result, err, func(tx *sql.Tx, unknown error) (T, error) {
		receipts := sqlite.RuleCatalogReceipts{Tx: tx}
		return record(tx, requiredCommandReceipt[storage.RuleCatalogReceiptKey]{find: receipts.Find, unknown: unknown})
	})
}
