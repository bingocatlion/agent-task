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

const (
	mongoMySQLReturnIssueSchemaVersion = 58
	mongoMySQLReturnIssueSchemaTable   = "execution_mongodb_return_issue_schema"
	mongoMySQLReturnIssueEvidenceTable = "execution_mongodb_return_issue_evidence"
)

func mongoMySQLReturnIssueCatalogSHA256() string {
	return mysqlReverseHash(migrations.ExecutionMySQLMongoReturnIssueRelease)
}

// ApplyMongoMySQLReverseCatalog attaches the optional native Issue return
// release to an empty, isolated MySQL candidate during offline maintenance.
func ApplyMongoMySQLReverseCatalog(ctx context.Context, db *sql.DB, uuid, database string) (string, error) {
	if db == nil || !mysqlReverseServerUUID.MatchString(uuid) || database == "" ||
		strings.TrimSpace(database) != database || strings.ContainsRune(database, 0) {
		return "", errors.New("MongoDB reverse candidate catalog requires the exact MySQL server UUID and database")
	}
	digest, err := applyMongoMySQLReverseCatalog(ctx, db, MySQLReverseCandidate{ServerUUID: uuid, Database: database})
	return digest, sanitizeMySQLReverseCandidateError(err)
}

func applyMongoMySQLReverseCatalog(ctx context.Context, db *sql.DB, candidate MySQLReverseCandidate) (string, error) {
	conn, release, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return "", err
	}
	defer release()
	var account string
	var maintenanceAccount bool
	if err := conn.QueryRowContext(ctx, `SELECT CURRENT_USER(), EXISTS (SELECT 1 FROM mysql.user
		WHERE CONCAT(User, '@', Host) = CURRENT_USER() AND Super_priv = 'Y' AND Create_user_priv = 'Y' AND Grant_priv = 'Y')`).
		Scan(&account, &maintenanceAccount); err != nil {
		return "", err
	}
	if !maintenanceAccount {
		return "", errors.New("MongoDB reverse candidate catalog requires a dedicated MySQL maintenance account")
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, candidate, account, true); err != nil {
		return "", err
	}
	var isolated bool
	if err := conn.QueryRowContext(ctx, `SELECT NOT EXISTS (SELECT 1 FROM information_schema.SCHEMATA
		WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys') AND SCHEMA_NAME <> DATABASE())
		AND NOT EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME IN (?, ?, ?, ?, ?, ?, ?, ?, ?))`, mysqlReverseJournal, mysqlReverseHandoffJournal,
		scyllaMySQLReverseCatalogLedger, scyllaMySQLReverseJournal, scyllaMySQLReverseNativeTable,
		scyllaMySQLRunnerHistoryLedger, scyllaMySQLReconciliationJournal, scyllaMySQLReturnJournal, scyllaMySQLReturnIssueSchemaTable).Scan(&isolated); err != nil {
		return "", err
	}
	if !isolated {
		return "", errors.New("MongoDB reverse catalog requires an isolated MySQL candidate without foreign reverse journals")
	}
	steps, err := mysqlPlan()
	if err != nil {
		return "", err
	}
	audit, err := inspectMySQL(ctx, conn, steps)
	if err != nil {
		return "", err
	}
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		return "", errors.New("MongoDB reverse catalog requires the complete initialized MySQL release catalog")
	}
	if present, err := mysqlTableExists(ctx, conn, mongoMySQLReturnIssueSchemaTable); err != nil {
		return "", err
	} else if present {
		found, err := readMongoMySQLReturnIssueCatalogLedger(ctx, conn)
		if err != nil {
			return "", err
		}
		if found {
			if err := checkMongoMySQLReturnIssueCatalogShape(ctx, conn); err != nil {
				return "", err
			}
			return mongoMySQLReturnIssueCatalogSHA256(), nil
		}
	}
	empty, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", err
	}
	defer empty.Rollback()
	if err := checkMySQLReverseCandidateJournalClosure(ctx, empty, nil, "", true); err != nil {
		return "", err
	}
	if err := empty.Commit(); err != nil {
		return "", err
	}
	// MySQL DDL commits each statement. The offline stage marker is first,
	// and retries resume an interrupted release only while the data is empty.
	for _, statement := range strings.Split(migrations.ExecutionMySQLMongoReturnIssueRelease, ";") {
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
	if err := checkMySQLReverseCandidateMaintenance(ctx, tx, candidate, account, true); err != nil {
		return "", err
	}
	if err := checkMySQLReverseJournalTable(ctx, tx, mongoMySQLReverseCandidateJournal); err != nil {
		return "", err
	}
	if err := checkMongoMySQLReturnIssueCatalogShape(ctx, tx); err != nil {
		return "", err
	}
	digest := mongoMySQLReturnIssueCatalogSHA256()
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+mongoMySQLReturnIssueSchemaTable+
		" (version, release_sha256, applied_at) VALUES (?, ?, UTC_TIMESTAMP(6))", mongoMySQLReturnIssueSchemaVersion, digest); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return digest, nil
}

func inspectMongoMySQLReturnIssueCatalog(ctx context.Context, conn mysqlReverseQueries) (bool, error) {
	var markers int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (?, ?)`, mongoMySQLReturnIssueSchemaTable,
		mongoMySQLReturnIssueEvidenceTable).Scan(&markers); err != nil {
		return false, err
	}
	if markers == 0 {
		return false, nil
	}
	if markers != 2 {
		return false, errors.New("MongoDB reverse candidate requires the complete audited native Issue SQL release")
	}
	if err := checkMongoMySQLReturnIssueCatalogShape(ctx, conn); err != nil {
		return false, err
	}
	found, err := readMongoMySQLReturnIssueCatalogLedger(ctx, conn)
	if err != nil {
		return false, err
	}
	if !found {
		return false, errors.New("MongoDB reverse candidate requires the exact audited native Issue SQL release")
	}
	return true, nil
}

func matchMongoMySQLReturnIssueCatalog(nativeCatalog bool, format int) error {
	if nativeCatalog != (format == MongoMySQLReverseNativeIssueFormat) {
		return errors.New("MongoDB reverse candidate format and audited native Issue SQL release must match")
	}
	return nil
}

func readMongoMySQLReturnIssueCatalogLedger(ctx context.Context, conn mysqlReverseQueries) (bool, error) {
	rows, err := conn.QueryContext(ctx, "SELECT version, release_sha256, applied_at FROM "+mongoMySQLReturnIssueSchemaTable+" LIMIT 2")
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
	if rows.Next() || version != mongoMySQLReturnIssueSchemaVersion || digest != mongoMySQLReturnIssueCatalogSHA256() || applied.IsZero() {
		return false, errors.New("MongoDB reverse candidate SQL ledger has invalid native Issue release evidence")
	}
	return true, rows.Err()
}

func checkMongoMySQLReturnIssueCatalogShape(ctx context.Context, conn mysqlReverseQueries) error {
	var exact bool
	err := conn.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) = 2 FROM information_schema.TABLES
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (?, ?) AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB')
		AND
		(SELECT COUNT(*) = 8 AND COALESCE(SUM(CASE
		   WHEN IS_NULLABLE <> 'NO' OR EXTRA <> '' THEN 0
		   WHEN TABLE_NAME = ? AND COLUMN_NAME = 'version' AND COLUMN_TYPE = 'int unsigned' THEN 1
		   WHEN TABLE_NAME = ? AND COLUMN_NAME = 'release_sha256' AND COLUMN_TYPE = 'char(64)' AND COLLATION_NAME = 'ascii_bin' THEN 1
		   WHEN TABLE_NAME = ? AND COLUMN_NAME = 'applied_at' AND COLUMN_TYPE = 'datetime(6)' THEN 1
		   WHEN TABLE_NAME = ? AND COLUMN_NAME = 'payload' AND COLUMN_TYPE = 'longblob' THEN 1
		   WHEN COLLATION_NAME = 'utf8mb4_0900_bin' AND (
		      (TABLE_NAME = ? AND COLUMN_NAME = 'kind' AND COLUMN_TYPE = 'varchar(32)') OR
		      (TABLE_NAME = ? AND COLUMN_NAME = 'record_id' AND COLUMN_TYPE = 'varchar(191)') OR
		      (TABLE_NAME IN ('tasks', 'issue_dispatch_attempts') AND COLUMN_TYPE = 'varchar(75)')
		   ) THEN 1 ELSE 0 END), 0) = 8
		 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND (
		   TABLE_NAME IN (?, ?) OR (TABLE_NAME = 'tasks' AND COLUMN_NAME = 'id') OR
		   (TABLE_NAME = 'issue_dispatch_attempts' AND COLUMN_NAME = 'task_id')))
		AND
		(SELECT COUNT(*) = 3 AND COUNT(SUB_PART) = 0
		   AND COALESCE(GROUP_CONCAT(IF(TABLE_NAME = ?, COLUMN_NAME, NULL) ORDER BY SEQ_IN_INDEX), '') = 'version'
		   AND COALESCE(GROUP_CONCAT(IF(TABLE_NAME = ?, COLUMN_NAME, NULL) ORDER BY SEQ_IN_INDEX), '') = 'kind,record_id'
		 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (?, ?) AND INDEX_NAME = 'PRIMARY')`,
		mongoMySQLReturnIssueSchemaTable, mongoMySQLReturnIssueEvidenceTable,
		mongoMySQLReturnIssueSchemaTable, mongoMySQLReturnIssueSchemaTable, mongoMySQLReturnIssueSchemaTable,
		mongoMySQLReturnIssueEvidenceTable, mongoMySQLReturnIssueEvidenceTable, mongoMySQLReturnIssueEvidenceTable,
		mongoMySQLReturnIssueSchemaTable, mongoMySQLReturnIssueEvidenceTable,
		mongoMySQLReturnIssueSchemaTable, mongoMySQLReturnIssueEvidenceTable,
		mongoMySQLReturnIssueSchemaTable, mongoMySQLReturnIssueEvidenceTable).Scan(&exact)
	if err != nil {
		return err
	}
	if !exact {
		return errors.New("MongoDB reverse candidate catalog differs from its audited native Issue SQL release")
	}
	return nil
}
