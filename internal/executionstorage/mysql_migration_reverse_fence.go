// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
)

type mysqlReverseQueries interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// MySQL reports its native GTID table compressor as a foreground daemon.
// Match its thread name and anonymous, hostless daemon identity together.
const mysqlReverseCandidateGTIDDaemon = `CAST(NAME AS BINARY) <=> 'thread/sql/compress_gtid_table'
	AND PROCESSLIST_USER IS NULL AND PROCESSLIST_HOST IS NULL
	AND CAST(PROCESSLIST_COMMAND AS BINARY) <=> 'Daemon'`

const mysqlReverseCandidateBlockingForeground = `TYPE = 'FOREGROUND' AND PROCESSLIST_ID IS NOT NULL
	AND PROCESSLIST_ID <> CONNECTION_ID() AND NOT (` + mysqlReverseCandidateGTIDDaemon + `)`

func checkMySQLReverseCandidateFence(ctx context.Context, conn mysqlReverseQueries, candidate MySQLReverseCandidate, staging, writing bool) error {
	account := candidate.ReaderAccount
	if staging {
		account = candidate.WriterAccount
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, candidate, account, writing); err != nil {
		return err
	}
	return checkMySQLReverseGrants(ctx, conn, func(grant string) bool {
		return mysqlReverseCandidateGrant(grant, candidate.Database, staging)
	})
}

func checkMySQLReverseCandidateMaintenance(ctx context.Context, conn mysqlReverseQueries, candidate MySQLReverseCandidate,
	wantAccount string, writing bool, peers ...string,
) error {
	blocking := mysqlReverseCandidateBlockingForeground
	extraUnlocked := ""
	var args []any
	if len(peers) != 0 {
		if len(peers) != 2 || !slices.Contains(peers, wantAccount) {
			return ErrMongoMySQLNativeFamilyAPIAuthority
		}
		apiUser, _, _ := strings.Cut(peers[0], "@")
		workerUser, _, _ := strings.Cut(peers[1], "@")
		if apiUser == workerUser {
			return ErrMongoMySQLNativeFamilyAPIAuthority
		}
		// Processlist exposes the login name without its grant host. Permit
		// that name only if the exact authorized host account is unique.
		var exact bool
		if err := conn.QueryRowContext(ctx, `SELECT COUNT(*)=2 AND COALESCE(SUM(
			CAST(CONCAT(User,'@',Host) AS BINARY) IN (?,?) AND Super_priv='N' AND Create_user_priv='N' AND Grant_priv='N'
		),0)=2 FROM mysql.user WHERE CAST(User AS BINARY) IN (?,?)`, peers[0], peers[1], apiUser, workerUser).Scan(&exact); err != nil {
			return err
		}
		if !exact {
			return ErrMongoMySQLNativeFamilyAPIAuthority
		}
		blocking += " AND (PROCESSLIST_USER IS NULL OR CAST(PROCESSLIST_USER AS BINARY) NOT IN (?,?))"
		extraUnlocked = " AND CAST(CONCAT(User,'@',Host) AS BINARY) NOT IN (?,?)"
		args = []any{apiUser, workerUser, peers[0], peers[1]}
	}

	var uuid, database, account string
	var instrumented, eventsDisabled, noActiveRole, noMandatoryRoles, noReplication, drained, accountsLocked bool
	var durableInnoDB, durableBinlog, writable bool
	if err := conn.QueryRowContext(ctx, `SELECT @@GLOBAL.server_uuid, DATABASE(), CURRENT_USER(),
		@@GLOBAL.performance_schema, @@GLOBAL.event_scheduler IN ('OFF','DISABLED'),
		CURRENT_ROLE() = 'NONE', @@GLOBAL.mandatory_roles = '',
		NOT EXISTS (SELECT 1 FROM performance_schema.replication_connection_configuration),
		NOT EXISTS (SELECT 1 FROM performance_schema.threads WHERE `+blocking+`),
		NOT EXISTS (SELECT 1 FROM mysql.user
			WHERE account_locked = 'N' AND CONCAT(User, '@', Host) <> CURRENT_USER()
			AND (Super_priv <> 'Y' OR Create_user_priv <> 'Y' OR Grant_priv <> 'Y')`+extraUnlocked+`),
		@@GLOBAL.innodb_flush_log_at_trx_commit = 1, NOT @@GLOBAL.log_bin OR @@GLOBAL.sync_binlog = 1,
		NOT @@GLOBAL.read_only AND NOT @@GLOBAL.super_read_only`, args...).Scan(&uuid, &database, &account,
		&instrumented, &eventsDisabled, &noActiveRole, &noMandatoryRoles, &noReplication, &drained, &accountsLocked,
		&durableInnoDB, &durableBinlog, &writable); err != nil {
		return fmt.Errorf("inspect MySQL reverse candidate fence: %w", err)
	}
	if uuid != candidate.ServerUUID || database != candidate.Database || account != wantAccount {
		return errors.New("MySQL reverse candidate server, database, or operation account differs from its explicit identity")
	}
	var failures []string
	for _, check := range []struct {
		ok    bool
		label string
	}{
		{instrumented, "performance schema disabled"},
		{eventsDisabled, "event scheduler enabled"},
		{noActiveRole, "active roles"},
		{noMandatoryRoles, "mandatory roles"},
		{noReplication, "replication channels configured"},
		{drained, "other foreground sessions"},
		{accountsLocked, "ordinary accounts unlocked"},
		{durableInnoDB, "InnoDB commit flushing disabled"},
		{durableBinlog, "binary log commit synchronization disabled"},
		{!writing || writable, "candidate read only"},
	} {
		if !check.ok {
			failures = append(failures, check.label)
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("MySQL reverse candidate requires a drained dedicated instance, locked ordinary accounts, disabled replication and events, and durable commits (%s)",
			strings.Join(failures, ", "))
	}
	return nil
}

func checkMySQLReverseGrants(ctx context.Context, conn mysqlReverseQueries, allowed func(string) bool) error {
	rows, err := conn.QueryContext(ctx, `SHOW GRANTS`)
	if err != nil {
		return fmt.Errorf("inspect MySQL reverse candidate account grants: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var grant string
		if err := rows.Scan(&grant); err != nil {
			return err
		}
		if !allowed(grant) {
			return errors.New("MySQL reverse candidate account has privileges outside its operation role")
		}
	}
	return rows.Err()
}

func mysqlReverseCandidateGrant(grant, database string, staging bool) bool {
	return mysqlReverseCandidateJournalGrant(grant, database, mysqlReverseJournal, staging)
}

func mysqlReverseCandidateJournalGrant(grant, database, journal string, staging bool) bool {
	privileges, object, ok := mysqlReverseGrantParts(grant)
	if !ok {
		return false
	}
	if mysqlReverseReadOnlyGrant(privileges, object) {
		return true
	}
	if !staging || !mysqlReverseCandidateInsertGrant(privileges) {
		return false
	}
	manifest := reverseManifestRelations
	if journal == mysqlReverseJournal {
		manifest = reverseManifestRelationsForFormat(postgresReverseIssueDispatchMigrationFormat)
	}
	for _, relation := range manifest {
		if object == quoteMySQLReverseName(database)+"."+quoteMySQLReverseName(relation.name) {
			return true
		}
	}
	return object == quoteMySQLReverseName(database)+"."+quoteMySQLReverseName(journal)
}

func mysqlReverseCandidateInsertGrant(privileges string) bool {
	parts := strings.Split(privileges, ", ")
	if !slices.Contains(parts, "INSERT") {
		return false
	}
	for _, privilege := range parts {
		if privilege != "INSERT" && privilege != "SELECT" {
			return false
		}
	}
	return true
}

func mysqlReverseGrantParts(grant string) (string, string, bool) {
	text, ok := strings.CutPrefix(grant, "GRANT ")
	if !ok || strings.Contains(text, " WITH GRANT OPTION") {
		return "", "", false
	}
	privileges, text, ok := strings.Cut(text, " ON ")
	if !ok {
		return "", "", false
	}
	object, _, ok := strings.Cut(text, " TO ")
	return privileges, object, ok
}

func mysqlReverseReadOnlyGrant(privileges, object string) bool {
	// Column-level SELECT on account metadata avoids exposing password hashes.
	return privileges == "USAGE" && object == "*.*" || privileges == "SELECT" ||
		strings.HasPrefix(privileges, "SELECT (") && strings.HasSuffix(privileges, ")") &&
			strings.Count(privileges, "(") == 1 && strings.Count(privileges, ")") == 1
}

func checkMySQLReverseCandidateClosure(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation, newStage bool) error {
	return checkMySQLReverseCandidateJournalClosure(ctx, tx, relations, mysqlReverseJournal, newStage)
}

func checkMySQLReverseCandidateJournalClosure(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation, journal string, newStage bool, auditedMetadata ...string) error {
	var foreignKeys bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = DATABASE()
	)`).Scan(&foreignKeys); err != nil {
		return err
	}
	if foreignKeys {
		return errors.New("MySQL reverse candidate catalog contains foreign keys outside the release projection")
	}
	rows, err := tx.QueryContext(ctx, `SELECT TABLE_NAME, TABLE_TYPE, ENGINE
		FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME`)
	if err != nil {
		return err
	}
	defer rows.Close()
	manifest := make(map[string]bool, len(relations))
	for _, relation := range relations {
		manifest[relation.name] = true
	}
	var empty []string
	for rows.Next() {
		var name, kind string
		var engine sql.NullString
		if err := rows.Scan(&name, &kind, &engine); err != nil {
			return err
		}
		if kind != "BASE TABLE" || engine.String != "InnoDB" {
			return fmt.Errorf("MySQL reverse candidate contains a view or non-InnoDB relation %s", name)
		}
		if name == "mantis_execution_schema_history" || name == journal || slices.Contains(auditedMetadata, name) ||
			!newStage && (manifest[name] || journal == mongoMySQLReverseCandidateJournal && name == mongoMySQLReverseHandoffJournal) {
			continue
		}
		empty = append(empty, name)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	for _, name := range empty {
		var present bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM `+quoteMySQLReverseName(name)+`)`).Scan(&present); err != nil {
			return err
		}
		if present {
			return fmt.Errorf("MySQL reverse candidate has conflicting existing rows in %s", name)
		}
	}
	return nil
}
