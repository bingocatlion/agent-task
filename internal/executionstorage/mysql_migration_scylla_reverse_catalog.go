// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/migrations"
)

const (
	scyllaMySQLReverseCatalogVersion = 53
	scyllaMySQLReverseCatalogLedger  = "execution_scylladb_reverse_schema"
	scyllaMySQLReverseJournal        = "execution_scylladb_reverse_migration_batches"
	scyllaMySQLReverseNativeTable    = "execution_scylladb_reverse_native_rows"
)

func scyllaMySQLReverseReleaseSHA() string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(migrations.ExecutionMySQLScyllaReverseRelease)))
}

// ApplyScyllaMySQLReverseCatalog attaches the opt-in release to an already
// initialized, dedicated and empty MySQL candidate. It never alters the
// general execution catalog ledger or runs from normal startup.
func ApplyScyllaMySQLReverseCatalog(ctx context.Context, db *sql.DB, uuid, database string) (string, error) {
	return applyScyllaMySQLReverseCatalogRelease(ctx, db, uuid, database, false)
}

func applyScyllaMySQLReverseCatalogRelease(ctx context.Context, db *sql.DB, uuid, database string, native bool) (string, error) {
	if db == nil || !mysqlReverseServerUUID.MatchString(uuid) || strings.TrimSpace(database) != database || database == "" {
		return "", errors.New("ScyllaDB reverse catalog requires the exact MySQL candidate server and database")
	}
	digest, err := applyScyllaMySQLReverseCatalog(ctx, db, MySQLReverseCandidate{ServerUUID: uuid, Database: database}, native)
	return digest, sanitizeMySQLReverseCandidateError(err)
}

func applyScyllaMySQLReverseCatalog(ctx context.Context, db *sql.DB, candidate MySQLReverseCandidate, native bool) (string, error) {
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return "", err
	}
	defer unlock()
	var account string
	if err := conn.QueryRowContext(ctx, `SELECT CURRENT_USER()`).Scan(&account); err != nil {
		return "", err
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, candidate, account, true); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLCandidateIsolation(ctx, conn); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return "", err
	}
	if present, err := mysqlTableExists(ctx, conn, scyllaMySQLReverseCatalogLedger); err != nil {
		return "", err
	} else if present {
		found, err := checkScyllaMySQLCatalogLedger(ctx, conn)
		if err != nil {
			return "", err
		}
		if found {
			format := 0
			if native {
				format, err = inspectScyllaMySQLArtifactKeyFormat(ctx, conn)
				if err != nil {
					return "", err
				}
			}
			err := checkScyllaMySQLCatalog(ctx, conn, format)
			return scyllaMySQLReverseReleaseSHA(), err
		}
	}
	// DDL autocommits. Require an empty candidate before any separate
	// release step and leave its offline marker even after partial failure.
	if err := withEmptyScyllaMySQLCandidate(ctx, conn); err != nil {
		return "", err
	}
	for _, statement := range strings.Split(migrations.ExecutionMySQLScyllaReverseRelease, ";") {
		if statement = strings.TrimSpace(statement); statement == "" {
			continue
		}
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return "", err
		}
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if err := checkScyllaMySQLCatalogShape(ctx, tx, 0); err != nil {
		return "", err
	}
	digest := scyllaMySQLReverseReleaseSHA()
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+scyllaMySQLReverseCatalogLedger+" (version,release_sha256,applied_at) VALUES (?,?,UTC_TIMESTAMP(6))",
		scyllaMySQLReverseCatalogVersion, digest); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return digest, nil
}

func checkScyllaMySQLBaseRelease(ctx context.Context, conn *sql.Conn) error {
	steps, err := mysqlPlan()
	if err != nil {
		return err
	}
	audit, err := inspectMySQL(ctx, conn, steps)
	if err != nil {
		return err
	}
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		return errors.New("ScyllaDB reverse candidate requires the complete initialized MySQL base catalog")
	}
	return nil
}

func withEmptyScyllaMySQLCandidate(ctx context.Context, conn *sql.Conn) error {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := checkScyllaMySQLCandidateClosure(ctx, tx, true); err != nil {
		return err
	}
	return tx.Commit()
}

func checkScyllaMySQLCatalog(ctx context.Context, conn *sql.Conn, format int) error {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := checkScyllaMySQLInstalledCatalogForFormat(ctx, tx, format); err != nil {
		return err
	}
	return tx.Commit()
}

func checkScyllaMySQLReverseCatalogForIntent(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReverseCandidateIntent) error {
	if err := checkScyllaMySQLNativeIssueCatalog(ctx, tx, intent.Source.Format); err != nil {
		return err
	}
	return checkScyllaMySQLInstalledCatalogForFormat(ctx, tx, intent.Source.Format)
}

func checkScyllaMySQLInstalledCatalogForFormat(ctx context.Context, tx *sql.Tx, format int) error {
	if err := checkScyllaMySQLCatalogShape(ctx, tx, format); err != nil {
		return err
	}
	found, err := checkScyllaMySQLCatalogLedger(ctx, tx)
	if err != nil {
		return err
	}
	if !found {
		return errors.New("ScyllaDB reverse MySQL candidate requires its exact audited SQL release")
	}
	return nil
}

func checkScyllaMySQLCatalogLedger(ctx context.Context, q mysqlReverseQueries) (bool, error) {
	rows, err := q.QueryContext(ctx, "SELECT version, release_sha256, applied_at FROM "+scyllaMySQLReverseCatalogLedger+" LIMIT 2")
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return false, rows.Err()
	}
	var version int
	var digest string
	var applied time.Time
	if err := rows.Scan(&version, &digest, &applied); err != nil {
		return false, err
	}
	if rows.Next() || version != scyllaMySQLReverseCatalogVersion || digest != scyllaMySQLReverseReleaseSHA() || applied.IsZero() {
		return false, errors.New("ScyllaDB reverse candidate SQL ledger has invalid release evidence")
	}
	return true, rows.Err()
}

func checkScyllaMySQLCatalogShape(ctx context.Context, tx *sql.Tx, format int) error {
	if err := checkMySQLReverseRowCatalog(ctx, tx, scyllaMySQLReverseRelations(format)); err != nil {
		return err
	}
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaMySQLReverseJournal); err != nil {
		return err
	}
	for _, name := range []string{scyllaMySQLReverseCatalogLedger, scyllaMySQLReverseNativeTable} {
		var engine string
		if err := tx.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES
			WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'`, name).Scan(&engine); err != nil || engine != "InnoDB" {
			return errors.New("ScyllaDB reverse candidate requires its InnoDB journal and native archive tables")
		}
	}
	var exactNative bool
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) = 2 AND SUM(CASE
		WHEN COLUMN_NAME = 'position' AND COLUMN_TYPE = 'int unsigned' AND COLUMN_KEY = 'PRI' AND IS_NULLABLE='NO' AND EXTRA='' THEN 1
		WHEN COLUMN_NAME = 'payload' AND COLUMN_TYPE = 'longblob' AND COLUMN_KEY = '' AND IS_NULLABLE='NO' AND EXTRA='' THEN 1
		ELSE 0 END) = 2 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?`, scyllaMySQLReverseNativeTable).Scan(&exactNative); err != nil || !exactNative {
		return errors.New("ScyllaDB reverse candidate native archive violates its SQL release shape")
	}
	for _, field := range []string{"run_nodes.node_id", "run_events.event_id", "run_events.node_id", "run_artifacts.id", "run_artifacts.node_id",
		"run_artifacts.blob_id", "run_artifact_blobs.id", "run_artifact_blob_chunks.blob_id"} {
		table, column, _ := strings.Cut(field, ".")
		var length int
		var collation string
		if err := tx.QueryRowContext(ctx, `SELECT CHARACTER_MAXIMUM_LENGTH, COLLATION_NAME FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME=? AND DATA_TYPE='varchar'`, table, column).
			Scan(&length, &collation); err != nil || length != 191 || collation != "utf8mb4_0900_bin" {
			return fmt.Errorf("ScyllaDB reverse candidate column %s lacks its audited binary identity width", field)
		}
	}
	return nil
}

// Check the actual storage bounds for every projected MySQL text cell,
// including referencing key columns. Runner-only columns are outside these
// SQL rows and remain in the required native archive.
func checkScyllaMySQLTextWidths(ctx context.Context, tx *sql.Tx, input []MySQLReverseStageRow) error {
	type extent struct{ characters, bytes int64 }
	limits := make(map[string]extent)
	rows, err := tx.QueryContext(ctx, `SELECT TABLE_NAME, COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND CHARACTER_SET_NAME='utf8mb4'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var table, column string
		var size extent
		if err := rows.Scan(&table, &column, &size.characters, &size.bytes); err != nil {
			return err
		}
		limits[table+"."+column] = size
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	for _, row := range input {
		for i, cell := range row.Values {
			if value, ok := cell.(string); ok {
				field := row.Table + "." + row.Columns[i]
				size := limits[field]
				if size.characters <= 0 || int64(utf8.RuneCountInString(value)) > size.characters || int64(len(value)) > size.bytes {
					return fmt.Errorf("ScyllaDB reverse candidate column %s cannot preserve the exact projected text width", field)
				}
			}
		}
	}
	return nil
}
