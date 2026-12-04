// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage/sqlite"
)

// A dedicated SQLite lock coordinates graph cleanup, artifact reads and backup
// copying without claiming the writer slot on the main database.
// SQLite releases the lock if the owning process exits.
func withGraphMaintenance[T any](ctx context.Context, store *Store, run func() (T, error)) (T, error) {
	db, err := sqlite.Open(store.graphMaintenancePath)
	if err != nil {
		var zero T
		return zero, err
	}
	value, err := inTx(ctx, db, func(_ *sql.Tx) (T, error) { return run() })
	return value, errors.Join(err, db.Close())
}
