// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/executionstorage"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/schema"
)

// OpenPostgresExecution admits only an audited release schema with a separate
// runtime role. All DDL runs via the explicit database administration command.
func OpenPostgresExecution(ctx context.Context, dsn string) (*Store, error) {
	conn, err := executionstorage.ConnectPostgres(ctx, dsn)
	if err != nil {
		return nil, err
	}
	audit, err := executionstorage.AuditPostgres(ctx, conn, CheckPostgresExecutionRuntime)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("execution PostgreSQL audit version %d/%d: %w", audit.Version, audit.TargetVersion, err)
	}
	if len(audit.Pending) != 0 {
		conn.Close()
		return nil, fmt.Errorf("execution PostgreSQL schema version %d, need %d (%s); run -db-action status then init or upgrade",
			audit.Version, audit.TargetVersion, audit.Pending[0].Filename)
	}
	db, err := postgresExecutionGorm(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	store := newStore(db)
	store.RunsRepo.postgresActionInbox = true
	store.RunsRepo.postgresFailureAcknowledgements = true
	return store, nil
}

func postgresExecutionGorm(conn gorm.ConnPool) (*gorm.DB, error) {
	return gorm.Open(postgres.New(postgres.Config{Conn: conn}), &gorm.Config{
		TranslateError: true, DisableAutomaticPing: true, Logger: logger.Default.LogMode(logger.Silent),
	})
}

// CheckPostgresExecutionRuntime checks permissions before reading the catalog.
// The execution role can use business tables and their sequences, and read
// the migration ledger. The migration role owns the schema and ledger.
func CheckPostgresExecutionRuntime(ctx context.Context, tx *sql.Tx) error {
	var usage, schemaCreate, ledgerWrite, stageAccess, cutoverAccess bool
	if err := tx.QueryRowContext(ctx, `SELECT has_schema_privilege('mantis_execution', 'USAGE'),
		has_schema_privilege('mantis_execution', 'CREATE'),
		has_table_privilege('mantis_execution.mantis_execution_schema_history', 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER'),
		has_any_column_privilege('mantis_execution.execution_migration_batches', 'SELECT,INSERT,UPDATE,REFERENCES')
			OR has_table_privilege('mantis_execution.execution_migration_batches', 'DELETE,TRUNCATE,TRIGGER'),
		has_any_column_privilege('mantis_execution.execution_migration_cutover', 'SELECT,INSERT,UPDATE,REFERENCES')
		OR has_table_privilege('mantis_execution.execution_migration_cutover', 'DELETE,TRUNCATE,TRIGGER')`).
		Scan(&usage, &schemaCreate, &ledgerWrite, &stageAccess, &cutoverAccess); err != nil {
		return err
	}
	if !usage || schemaCreate || ledgerWrite || stageAccess || cutoverAccess {
		return errors.New("execution PostgreSQL runtime requires schema USAGE and a read-only migration ledger; use a separate migration role")
	}
	var allowed bool
	if err := tx.QueryRowContext(ctx, `SELECT mantis_execution.execution_migration_runtime_allowed()`).Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return errors.New("execution PostgreSQL runtime is fenced pending an authorized migration cutover for this role")
	}
	var inaccessible string
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT c.relname FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'mantis_execution'
		AND ((c.relkind IN ('r','p') AND c.relname NOT IN ('mantis_execution_schema_history','execution_migration_batches','execution_migration_cutover',
			'execution_run_failure_episodes','execution_run_failure_acknowledgements') AND NOT (
			has_table_privilege(c.oid, 'SELECT') AND has_table_privilege(c.oid, 'INSERT') AND
			has_table_privilege(c.oid, 'UPDATE') AND
			(c.relname = 'issue_dispatch_attempts' OR has_table_privilege(c.oid, 'DELETE'))))
		OR (c.relkind = 'S' AND NOT has_sequence_privilege(c.oid, 'USAGE'))) ORDER BY c.relname LIMIT 1), '')`).Scan(&inaccessible); err != nil {
		return err
	}
	if inaccessible != "" {
		return fmt.Errorf("execution PostgreSQL runtime grants are incomplete for %s", inaccessible)
	}
	if err := CheckPostgresExecutionCatalog(ctx, tx); err != nil {
		return err
	}
	return checkPostgresFailureAcknowledgementRuntime(ctx, tx)
}

// CheckPostgresExecutionCatalog is also called from the release transaction,
// before the SQL and its ledger become visible to a runtime connection.
func CheckPostgresExecutionCatalog(ctx context.Context, tx *sql.Tx) error {
	db, err := postgresExecutionGorm(tx)
	if err != nil {
		return err
	}
	type columnKey struct{ TableName, ColumnName string }
	type column struct {
		TableName  string
		ColumnName string
		TypeName   string
		Identity   bool
		NotNull    bool `gorm:"column:not_null"`
	}
	var columns []column
	if err := db.WithContext(ctx).Raw(`SELECT c.relname AS table_name, a.attname AS column_name,
		t.typname AS type_name, a.attidentity <> '' AS identity, a.attnotnull AS not_null
		FROM pg_namespace n JOIN pg_class c ON c.relnamespace = n.oid
		JOIN pg_attribute a ON a.attrelid = c.oid JOIN pg_type t ON t.oid = a.atttypid
		WHERE n.nspname = 'mantis_execution' AND c.relkind IN ('r','p') AND a.attnum > 0 AND NOT a.attisdropped`).Scan(&columns).Error; err != nil {
		return fmt.Errorf("read execution PostgreSQL columns: %w", err)
	}
	present := make(map[columnKey]column, len(columns))
	for _, col := range columns {
		present[columnKey{col.TableName, col.ColumnName}] = col
	}
	type indexKey struct{ TableName, IndexName string }
	type index struct {
		TableName string
		IndexName string
		Columns   string
		IsPrimary bool
		IsUnique  bool
		IsPartial bool
	}
	var indexes []index
	if err := db.WithContext(ctx).Raw(`SELECT c.relname AS table_name, i.relname AS index_name,
		k.indisprimary AS is_primary, k.indisunique AS is_unique, k.indpred IS NOT NULL AS is_partial,
		(SELECT string_agg(pg_get_indexdef(i.oid, p, true), ',' ORDER BY p)
		 FROM generate_series(1, k.indnkeyatts) AS p) AS columns
		FROM pg_namespace n JOIN pg_class c ON c.relnamespace = n.oid
		JOIN pg_index k ON k.indrelid = c.oid JOIN pg_class i ON i.oid = k.indexrelid
		WHERE n.nspname = 'mantis_execution' AND k.indisvalid AND k.indisready`).Scan(&indexes).Error; err != nil {
		return fmt.Errorf("read execution PostgreSQL indexes: %w", err)
	}
	indexed := make(map[indexKey]index, len(indexes))
	for _, item := range indexes {
		name := item.IndexName
		if item.IsPrimary {
			name = "PRIMARY"
		}
		indexed[indexKey{item.TableName, name}] = item
	}
	const stageLedger = "execution_migration_batches"
	for name, want := range map[string]string{"batch_id": "text", "project_id": "text", "source_sha256": "text", "target_sha256": "text",
		"dispatch_sha256": "text", "counts": "jsonb", "run_ids": "jsonb", "completed_at": "timestamptz",
		"source_identity_sha256": "text", "anchor_sha256": "text"} {
		if present[columnKey{stageLedger, name}].TypeName != want {
			return fmt.Errorf("execution PostgreSQL migration receipt catalog has an incompatible %s", name)
		}
	}
	if indexed[indexKey{stageLedger, "PRIMARY"}].Columns != "batch_id" {
		return errors.New("execution PostgreSQL migration receipt catalog requires the batch key")
	}
	distinctProject := indexed[indexKey{stageLedger, "execution_migration_batches_project_id_key"}]
	if !distinctProject.IsUnique || distinctProject.IsPartial || distinctProject.Columns != "project_id" {
		return errors.New("execution PostgreSQL migration receipt catalog requires a unique project key")
	}
	const cutover = "execution_migration_cutover"
	for name, want := range map[string]string{"singleton": "bool", "batch_id": "text", "runtime_role": "name", "runtime_role_oid": "oid",
		"target_database": "name", "target_database_oid": "oid", "state": "text", "prepared_at": "timestamptz", "decided_at": "timestamptz"} {
		if present[columnKey{cutover, name}].TypeName != want {
			return fmt.Errorf("execution PostgreSQL cutover catalog has an incompatible %s", name)
		}
	}
	if indexed[indexKey{cutover, "PRIMARY"}].Columns != "singleton" {
		return errors.New("execution PostgreSQL cutover catalog requires a singleton journal key")
	}
	var gate bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_proc p
		WHERE p.oid = to_regprocedure('mantis_execution.execution_migration_runtime_allowed()') AND p.prosecdef
		AND p.prorettype = 'pg_catalog.bool'::regtype AND p.provolatile = 's'
		AND 'search_path=pg_catalog, pg_temp' = ANY(p.proconfig)
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner)))
			WHERE grantee = 0 AND privilege_type = 'EXECUTE'))`).Scan(&gate)
	if err != nil || !gate {
		return errors.New("execution PostgreSQL cutover catalog requires the restricted runtime gate")
	}
	const dispatchAttempts = "issue_dispatch_attempts"
	for _, model := range allModels() {
		stmt := &gorm.Statement{DB: db}
		if err := stmt.Parse(model); err != nil {
			return err
		}
		table := stmt.Schema.Table
		for _, field := range stmt.Schema.Fields {
			if field.DBName == "" {
				continue
			}
			col, exists := present[columnKey{table, field.DBName}]
			if !exists {
				return fmt.Errorf("execution PostgreSQL catalog is missing %s.%s", table, field.DBName)
			}
			if !compatiblePostgresType(col.TypeName, field) || field.TagSettings["AUTOINCREMENT"] != "" && field.AutoIncrement && !col.Identity {
				return fmt.Errorf("execution PostgreSQL catalog has an incompatible %s.%s type or identity (%s)", table, field.DBName, col.TypeName)
			}
			if table == dispatchAttempts && !col.NotNull {
				return fmt.Errorf("execution PostgreSQL catalog requires %s.%s to be NOT NULL", table, field.DBName)
			}
		}
		if len(stmt.Schema.PrimaryFieldDBNames) > 0 && indexed[indexKey{table, "PRIMARY"}].Columns != strings.Join(stmt.Schema.PrimaryFieldDBNames, ",") {
			return fmt.Errorf("execution PostgreSQL catalog has an incompatible primary key for %s", table)
		}
		for _, key := range stmt.Schema.ParseIndexes() {
			actual, ok := indexed[indexKey{table, key.Name}]
			var expected []string
			for _, field := range key.Fields {
				expected = append(expected, field.DBName)
			}
			if !ok || actual.IsUnique != (key.Class == "UNIQUE") || actual.IsPartial || actual.Columns != strings.Join(expected, ",") {
				return fmt.Errorf("execution PostgreSQL catalog has an incompatible index %s on %s (%q, expected %q)",
					key.Name, table, actual.Columns, strings.Join(expected, ","))
			}
		}
	}
	if err := checkPostgresActionInboxCatalog(ctx, tx); err != nil {
		return err
	}
	return checkPostgresFailureAcknowledgementCatalog(ctx, tx)
}

func compatiblePostgresType(actual string, field *schema.Field) bool {
	switch field.DataType {
	case "json":
		return actual == "jsonb"
	case "mediumblob", "longblob", schema.Bytes:
		return actual == "bytea"
	case "mediumtext", "text", schema.String:
		return actual == "text" || actual == "varchar"
	case schema.Bool:
		return actual == "bool"
	case schema.Int, schema.Uint:
		return actual == "int8"
	case schema.Time:
		return actual == "timestamptz"
	case schema.Float:
		return actual == "float8"
	default:
		return strings.HasPrefix(string(field.DataType), "varchar(") && actual == "varchar"
	}
}
