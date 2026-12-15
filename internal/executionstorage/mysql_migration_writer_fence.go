// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"
)

func identifyMySQLMigrationSource(ctx context.Context, conn *sql.Conn) (string, error) {
	var instance, database string
	if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid, DATABASE()").Scan(&instance, &database); err != nil || instance == "" || database == "" {
		return "", errors.New("could not identify the pinned MySQL source server and database")
	}
	digest := sha256.Sum256([]byte("mysql-execution-source-v1\x00" + instance + "\x00" + database))
	return hex.EncodeToString(digest[:]), nil
}

func checkDurableMySQLCutoverFence(ctx context.Context, conn mysqlReverseQueries) error {
	if err := checkMySQLMigrationSourceFence(ctx, conn); err != nil {
		return err
	}
	var persisted, noReplication bool
	err := conn.QueryRowContext(ctx, `SELECT @@GLOBAL.persisted_globals_load AND EXISTS (
		SELECT 1 FROM performance_schema.persisted_variables WHERE LOWER(VARIABLE_NAME) = 'super_read_only'
		AND UPPER(VARIABLE_VALUE) IN ('ON', '1')),
		NOT EXISTS (SELECT 1 FROM performance_schema.replication_connection_configuration)`).Scan(&persisted, &noReplication)
	if err != nil {
		return errors.New("migration cutover could not verify durable MySQL maintenance and replication settings")
	}
	if !persisted || !noReplication {
		return errors.New("migration cutover requires persisted MySQL super_read_only and no configured replication channels")
	}
	return nil
}

// The maintenance fence covers the whole MySQL instance. Keep the same
// session through the source snapshot and target commit.
func lockMySQLMigrationSource(ctx context.Context, source *sql.DB) (*sql.Conn, error) {
	if source == nil {
		return nil, errors.New("migration-stage requires an explicit MySQL source")
	}
	conn, err := source.Conn(ctx)
	if err != nil {
		return nil, errors.New("migration-stage could not open its dedicated MySQL source session")
	}
	if err := checkMySQLMigrationSourceFence(ctx, conn); err != nil {
		conn.Close()
		return nil, err
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := conn.ExecContext(deadline, "FLUSH TABLES WITH READ LOCK"); err != nil {
		discardMySQLConnection(conn)
		return nil, errors.New("migration-stage could not acquire the MySQL global read lock; drain writers and grant FLUSH_TABLES")
	}
	if err := checkMySQLMigrationSourceFence(ctx, conn); err != nil {
		unlockMySQLMigrationSource(conn)
		return nil, err
	}
	return conn, nil
}

func checkMySQLMigrationSourceFence(ctx context.Context, conn mysqlReverseQueries) error {
	var readOnly, instrumented bool
	if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.super_read_only, @@GLOBAL.performance_schema").Scan(&readOnly, &instrumented); err != nil {
		return errors.New("migration-stage could not verify the MySQL source maintenance settings")
	}
	if !readOnly || !instrumented {
		return errors.New("migration-stage requires MySQL super_read_only and performance_schema")
	}
	var applying bool
	if err := conn.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM performance_schema.replication_applier_status WHERE SERVICE_STATE = 'ON')").Scan(&applying); err != nil {
		return errors.New("migration-stage could not verify the MySQL replication applier state")
	}
	if applying {
		return errors.New("migration-stage requires stopped MySQL replication appliers")
	}
	return nil
}

func unlockMySQLMigrationSource(conn *sql.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := conn.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
		discardMySQLConnection(conn)
		return
	}
	conn.Close()
}
