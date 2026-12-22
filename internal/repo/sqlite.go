// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"context"

	"agentflow/internal/executionstorage"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// OpenSQLite attaches the same domain repositories to the audited execution file.
func OpenSQLite(ctx context.Context, path string) (*Store, error) {
	conn, err := executionstorage.OpenSQLite(ctx, path)
	if err != nil {
		return nil, err
	}
	db, err := gorm.Open(sqlite.Dialector{Conn: conn}, &gorm.Config{
		TranslateError: true,
		Logger:         logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		conn.Close()
		return nil, err
	}
	store := newStore(db)
	store.RunsRepo.sqliteActionInbox = true
	return store, nil
}
