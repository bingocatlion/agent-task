// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"agentflow/migrations"
)

// ScyllaMySQLNativeIssueCatalogVersion identifies the optional SQL release.
const ScyllaMySQLNativeIssueCatalogVersion = 59

const (
	scyllaMySQLReturnIssueSchemaTable = "execution_scylladb_return_issue_schema"
	scyllaMySQLReturnIssueSchemaFile  = "059_mantis_execution_mysql_scylla_return_issue_evidence.sql"
	scyllaMySQLReverseArtifactTable   = "run_artifacts"
)

// ApplyScyllaMySQLNativeIssueReverseCatalog extends an empty, fenced ScyllaDB
// reverse candidate with the audited native Task identity widths.
func ApplyScyllaMySQLNativeIssueReverseCatalog(ctx context.Context, db *sql.DB, uuid, database string) (string, error) {
	if _, err := applyScyllaMySQLReverseCatalogRelease(ctx, db, uuid, database, true); err != nil {
		return "", err
	}
	digest, err := applyScyllaMySQLNativeIssueReverseCatalog(ctx, db, MySQLReverseCandidate{ServerUUID: uuid, Database: database})
	return digest, sanitizeMySQLReverseCandidateError(err)
}

func applyScyllaMySQLNativeIssueReverseCatalog(ctx context.Context, db *sql.DB, candidate MySQLReverseCandidate) (string, error) {
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return "", err
	}
	defer unlock()
	var account string
	if err := conn.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&account); err != nil {
		return "", err
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, candidate, account, true); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLCandidateIsolation(ctx, conn); err != nil {
		return "", err
	}
	format, err := inspectScyllaMySQLArtifactKeyFormat(ctx, conn)
	if err != nil {
		return "", err
	}
	if err := checkScyllaMySQLCatalog(ctx, conn, format); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return "", err
	}
	present, err := mysqlTableExists(ctx, conn, scyllaMySQLReturnIssueSchemaTable)
	if err != nil {
		return "", err
	}
	var state string
	if present {
		state, err = readScyllaMySQLNativeIssueCatalog(ctx, conn)
		if err != nil {
			return "", err
		}
		if state == "applied" {
			if err := checkScyllaMySQLNativeIssueShape(ctx, conn); err != nil {
				return "", err
			}
			return scyllaMySQLNativeIssueReleaseSHA(), nil
		}
	}
	if format == ScyllaMySQLReverseNativeIssueFormat && state == "" {
		return "", errors.New("ScyllaDB reverse candidate has a native artifact key without its prepared SQL release")
	}

	// Empty candidates can resume 059 after an interrupted ALTER. Record
	// the immutable prepared release first because MySQL DDL autocommits.
	empty, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", err
	}
	defer empty.Rollback()
	if err := checkScyllaMySQLCandidateRelations(ctx, empty, true, false, false, false, ScyllaMySQLReverseNativeIssueFormat); err != nil {
		return "", err
	}
	if err := empty.Commit(); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLNativeIssueWidths(ctx, conn, true); err != nil {
		return "", err
	}
	statements := strings.Split(strings.TrimSpace(migrations.ExecutionMySQLScyllaNativeIssueReverseRelease), ";")
	if len(statements) != 5 || statements[4] != "" {
		return "", errors.New("invalid embedded ScyllaDB native Issue SQL release")
	}
	if _, err := conn.ExecContext(ctx, strings.TrimSpace(statements[0])); err != nil {
		return "", err
	}
	state, err = readScyllaMySQLNativeIssueCatalog(ctx, conn)
	if err != nil {
		return "", err
	}
	if state == "" {
		if _, err := conn.ExecContext(ctx, "INSERT INTO "+scyllaMySQLReturnIssueSchemaTable+
			" (version,filename,release_sha256,state,started_at) VALUES (?,?,?,'prepared',UTC_TIMESTAMP(6))",
			ScyllaMySQLNativeIssueCatalogVersion, scyllaMySQLReturnIssueSchemaFile, scyllaMySQLNativeIssueReleaseSHA()); err != nil {
			return "", err
		}
	}
	for _, ddl := range statements[1:4] {
		if _, err := conn.ExecContext(ctx, strings.TrimSpace(ddl)); err != nil {
			return "", err
		}
	}
	if err := checkScyllaMySQLNativeIssueShape(ctx, conn); err != nil {
		return "", err
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, candidate, account, true); err != nil {
		return "", err
	}
	updated, err := conn.ExecContext(ctx, "UPDATE "+scyllaMySQLReturnIssueSchemaTable+
		" SET state='applied',applied_at=UTC_TIMESTAMP(6) WHERE version=? AND filename=? AND release_sha256=? AND state='prepared' AND applied_at IS NULL",
		ScyllaMySQLNativeIssueCatalogVersion, scyllaMySQLReturnIssueSchemaFile, scyllaMySQLNativeIssueReleaseSHA())
	if err != nil {
		return "", err
	}
	if affected, err := updated.RowsAffected(); err != nil || affected != 1 {
		return "", errors.New("ScyllaDB reverse candidate could not finalize its prepared native Issue release")
	}
	return scyllaMySQLNativeIssueReleaseSHA(), nil
}

func scyllaMySQLNativeIssueReleaseSHA() string {
	return mysqlReverseHash(migrations.ExecutionMySQLScyllaNativeIssueReverseRelease)
}

// checkScyllaMySQLNativeIssueCatalog requires the exact width release for v3
// and prevents a v1/v2 command from accepting a partially upgraded candidate.
func checkScyllaMySQLNativeIssueCatalog(ctx context.Context, q mysqlReverseQueries, format int) error {
	var present bool
	if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?)`, scyllaMySQLReturnIssueSchemaTable).Scan(&present); err != nil {
		return err
	}
	if present != scyllaMySQLReverseUsesNativeIssueCatalog(format) {
		return errors.New("ScyllaDB reverse format does not match the candidate native Issue SQL release")
	}
	if !present {
		return nil
	}
	state, err := readScyllaMySQLNativeIssueCatalog(ctx, q)
	if err != nil {
		return err
	}
	if state != "applied" {
		return errors.New("ScyllaDB reverse candidate requires the audited applied native Issue SQL release")
	}
	return checkScyllaMySQLNativeIssueShape(ctx, q)
}

// The native release may resume between changing the artifact key and sealing
// its prepared receipt. Any other physical key is outside both release plans.
func inspectScyllaMySQLArtifactKeyFormat(ctx context.Context, q mysqlReverseQueries) (int, error) {
	var columns string
	var full bool
	if err := q.QueryRowContext(ctx, `SELECT COALESCE(GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX),''),
		COUNT(SUB_PART)=0 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND INDEX_NAME='PRIMARY'`,
		scyllaMySQLReverseArtifactTable).Scan(&columns, &full); err != nil {
		return 0, err
	}
	if full {
		switch columns {
		case "id":
			return 0, nil
		case "run_id,id":
			return ScyllaMySQLReverseNativeIssueFormat, nil
		}
	}
	return 0, errors.New("ScyllaDB reverse candidate has an incompatible artifact key")
}

func checkScyllaMySQLNativeIssueShape(ctx context.Context, q mysqlReverseQueries) error {
	if err := checkScyllaMySQLNativeIssueWidths(ctx, q, false); err != nil {
		return err
	}
	format, err := inspectScyllaMySQLArtifactKeyFormat(ctx, q)
	if err != nil {
		return err
	}
	var exact bool
	if err := q.QueryRowContext(ctx, `SELECT COUNT(*)=2 AND SUM(CASE
		WHEN COLLATION_NAME='utf8mb4_0900_bin' AND IS_NULLABLE='NO' AND
		 ((COLUMN_NAME='run_id' AND COLUMN_TYPE='varchar(64)') OR (COLUMN_NAME='id' AND COLUMN_TYPE='varchar(191)')) THEN 1
		ELSE 0 END)=2 FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME IN ('run_id','id')`,
		scyllaMySQLReverseArtifactTable).Scan(&exact); err != nil {
		return err
	}
	if format != ScyllaMySQLReverseNativeIssueFormat || !exact {
		return errors.New("ScyllaDB reverse candidate native Issue SQL release requires a binary Run-scoped artifact key")
	}
	return nil
}

func readScyllaMySQLNativeIssueCatalog(ctx context.Context, q mysqlReverseQueries) (string, error) {
	var exact bool
	if err := q.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*)=1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?
		 AND TABLE_TYPE='BASE TABLE' AND ENGINE='InnoDB')
		AND (SELECT COUNT(*)=6 AND SUM(CASE
		  WHEN EXTRA<>'' THEN 0
		  WHEN COLUMN_NAME='version' AND COLUMN_TYPE='int unsigned' AND COLUMN_KEY='PRI' AND IS_NULLABLE='NO' THEN 1
		  WHEN COLUMN_NAME='filename' AND COLUMN_TYPE='varchar(128)' AND COLLATION_NAME='ascii_bin' AND COLUMN_KEY='' AND IS_NULLABLE='NO' THEN 1
		  WHEN COLUMN_NAME='release_sha256' AND COLUMN_TYPE='char(64)' AND COLLATION_NAME='ascii_bin' AND COLUMN_KEY='' AND IS_NULLABLE='NO' THEN 1
		  WHEN COLUMN_NAME='state' AND COLUMN_TYPE='varchar(16)' AND COLLATION_NAME='ascii_bin' AND COLUMN_KEY='' AND IS_NULLABLE='NO' THEN 1
		  WHEN COLUMN_NAME='started_at' AND COLUMN_TYPE='datetime(6)' AND COLUMN_KEY='' AND IS_NULLABLE='NO' THEN 1
		  WHEN COLUMN_NAME='applied_at' AND COLUMN_TYPE='datetime(6)' AND COLUMN_KEY='' AND IS_NULLABLE='YES' THEN 1
		  ELSE 0 END)=6 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?)`,
		scyllaMySQLReturnIssueSchemaTable, scyllaMySQLReturnIssueSchemaTable).Scan(&exact); err != nil {
		return "", err
	}
	if !exact {
		return "", errors.New("ScyllaDB reverse candidate native Issue SQL ledger has an unexpected schema")
	}
	rows, err := q.QueryContext(ctx, "SELECT version,filename,release_sha256,state,started_at,applied_at FROM "+scyllaMySQLReturnIssueSchemaTable+" LIMIT 2")
	if err != nil {
		return "", err
	}
	defer rows.Close()
	if !rows.Next() {
		return "", rows.Err()
	}
	var version int
	var filename, digest, state string
	var started time.Time
	var applied sql.NullTime
	if err := rows.Scan(&version, &filename, &digest, &state, &started, &applied); err != nil {
		return "", err
	}
	if rows.Next() || version != ScyllaMySQLNativeIssueCatalogVersion || filename != scyllaMySQLReturnIssueSchemaFile ||
		digest != scyllaMySQLNativeIssueReleaseSHA() || started.IsZero() ||
		!(state == "prepared" && !applied.Valid || state == "applied" && applied.Valid && !applied.Time.Before(started)) {
		return "", errors.New("ScyllaDB reverse candidate native Issue SQL ledger has invalid release evidence")
	}
	return state, rows.Err()
}

func checkScyllaMySQLNativeIssueWidths(ctx context.Context, q mysqlReverseQueries, allowOriginal bool) error {
	var exact bool
	if err := q.QueryRowContext(ctx, `SELECT COUNT(*)=2 AND SUM(CASE
	  WHEN IS_NULLABLE='NO' AND EXTRA='' AND COLUMN_KEY='PRI' AND CHARACTER_SET_NAME='utf8mb4' AND
	   (COLUMN_TYPE='varchar(75)' AND COLLATION_NAME='utf8mb4_0900_bin' OR ? AND COLUMN_TYPE='varchar(64)') THEN 1 ELSE 0 END)=2
	  FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND
	  ((TABLE_NAME='tasks' AND COLUMN_NAME='id') OR (TABLE_NAME='issue_dispatch_attempts' AND COLUMN_NAME='task_id'))`, allowOriginal).Scan(&exact); err != nil {
		return err
	}
	if !exact {
		return errors.New("ScyllaDB reverse candidate cannot preserve the native Issue Task identity widths")
	}
	return nil
}
