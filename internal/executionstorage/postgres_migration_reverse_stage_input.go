// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const PostgresMySQLReverseStageInputVersion = 1

type PostgresMySQLReverseStageInput struct {
	Version                     int
	Plan                        PostgresMySQLReversePlan
	OriginalMySQLIdentitySHA256 string
	ForwardDispatchSHA256       string
}

type PostgresMySQLReverseStageRow = MySQLReverseStageRow

// WithPostgresMySQLReverseStageInput validates the entire snapshot against the
// operator's reverse-plan digest before requesting a row visitor. A destination
// transaction can receive rows in that visitor and commit after this function
// returns successfully.
func WithPostgresMySQLReverseStageInput(ctx context.Context, source *sql.DB, intent MySQLPostgresCutover,
	reverseSHA string, checkCatalog func(context.Context, *sql.Tx) error,
	prepare func(PostgresMySQLReverseStageInput) (func(PostgresMySQLReverseStageRow) error, error),
) error {
	if !migrationDigestPattern.MatchString(reverseSHA) {
		return errors.New("PostgreSQL reverse stage requires the exact SHA-256 from migration-reverse-plan")
	}
	if checkCatalog == nil || prepare == nil {
		return errors.New("PostgreSQL reverse stage requires a release catalog check and a snapshot consumer")
	}
	checkUnfilteredCatalog := func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SET LOCAL row_security = off`); err != nil {
			return err
		}
		return checkCatalog(ctx, tx)
	}
	return withPostgresReverseSnapshot(ctx, source, intent, checkUnfilteredCatalog,
		func(tx *sql.Tx, staged postgresMigrationBatchRecord, activated postgresCutoverRecord) error {
			if err := checkPostgresReverseStageCursors(ctx, tx, staged.ProjectID); err != nil {
				return err
			}
			plan, err := collectPostgresReversePlan(ctx, tx, staged, activated.RuntimeRole, true)
			if err != nil {
				return err
			}
			if len(plan.MissingOriginalRunIDs) != 0 {
				return errors.New("PostgreSQL reverse stage cannot reconcile a missing original Run")
			}
			if plan.SourceSHA256 != reverseSHA {
				return errors.New("PostgreSQL reverse source digest changed since migration-reverse-plan")
			}
			input := PostgresMySQLReverseStageInput{
				Version: PostgresMySQLReverseStageInputVersion, Plan: plan,
				OriginalMySQLIdentitySHA256: activated.SourceIdentitySHA256,
				ForwardDispatchSHA256:       staged.DispatchSHA256,
			}
			visit, err := prepare(input)
			if err != nil {
				return err
			}
			if visit == nil {
				return errors.New("PostgreSQL reverse stage requires a row visitor")
			}
			return walkPostgresReverseStageRows(ctx, tx, plan.DigestFormat, visit)
		})
}

func checkPostgresReverseStageCoverage(ctx context.Context, tx *sql.Tx, format string) error {
	types := map[string]string{"s": "text", "i": "int8", "b": "bool", "d": "timestamptz", "j": "jsonb", "x": "bytea"}
	relations := reverseManifestRelationsForFormat(format)
	if relations == nil {
		return errors.New("unsupported PostgreSQL reverse stage digest format")
	}
	supported := make(map[string]map[string]string, len(relations))
	for _, relation := range relations {
		fields := strings.Fields(relation.columns)
		columns := make(map[string]string, len(fields))
		for _, field := range fields {
			name, kind, _ := strings.Cut(field, ":")
			columns[name] = types[kind]
		}
		supported[relation.name] = columns
	}

	rows, err := tx.QueryContext(ctx, `SELECT c.relname, c.relkind::text, a.attname, t.typname
		FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
		WHERE n.nspname = 'mantis_execution' AND c.relkind IN ('r','p','m','f')
		ORDER BY c.relname COLLATE "C", a.attnum`)
	if err != nil {
		return postgresMigrationStageError("read PostgreSQL reverse stage scope", err)
	}
	defer rows.Close()
	var unsupported []string
	var previous string
	for rows.Next() {
		var table, kind string
		var column, datatype sql.NullString
		if err := rows.Scan(&table, &kind, &column, &datatype); err != nil {
			return postgresMigrationStageError("decode PostgreSQL reverse stage scope", err)
		}
		if kind == "f" {
			return errors.New("PostgreSQL reverse stage source contains an unsupported foreign table")
		}
		if columns := supported[table]; columns != nil {
			if kind != "r" || !column.Valid || !datatype.Valid || columns[column.String] != datatype.String {
				return fmt.Errorf("PostgreSQL reverse stage cannot represent the current %s relation shape", table)
			}
			continue
		}
		switch table {
		case "mantis_execution_schema_history", "execution_migration_batches", "execution_migration_cutover":
			continue
		case "engine_instances", "run_admission_locks":
			// The offline scope check rejects live heartbeats. Admission lock
			// rows are transaction bookkeeping recreated by the runtime.
			continue
		}
		if previous != table {
			unsupported = append(unsupported, table)
			previous = table
		}
	}
	if err := rows.Err(); err != nil {
		return postgresMigrationStageError("stream PostgreSQL reverse stage scope", err)
	}
	rows.Close()

	var extra bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mantis_execution.definition_revisions
		WHERE kind IS DISTINCT FROM 'workflow')`).Scan(&extra); err != nil {
		return postgresMigrationStageError("check PostgreSQL reverse stage revision scope", err)
	}
	if extra {
		return errors.New("PostgreSQL reverse stage has non-workflow definition revisions outside its scope")
	}
	// Activation and the reverse plan are already confined to one project in
	// a dedicated execution catalog. Unlisted relations can hold globally keyed
	// users, catalogs, and receipts without a project discriminator. An empty
	// relation is the evidence that this version would leave no such rows out.
	for _, table := range unsupported {
		name := pgx.Identifier{"mantis_execution", table}.Sanitize()
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM `+name+`)`).Scan(&extra); err != nil {
			return postgresMigrationStageError("check PostgreSQL reverse stage scope for "+table, err)
		}
		if extra {
			return fmt.Errorf("PostgreSQL reverse stage has rows in %s outside its settled-history scope", table)
		}
	}
	return nil
}

func checkPostgresReverseStageCursors(ctx context.Context, tx *sql.Tx, projectID string) error {
	var invalid bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM mantis_execution.runs WHERE log_sequence < 0 OR telemetry_sequence < 0
	) OR EXISTS (
		SELECT 1 FROM mantis_execution.run_logs l JOIN mantis_execution.runs r ON r.id = l.run_id
		WHERE l.seq <= 0 OR r.log_sequence IS NULL OR l.seq > r.log_sequence
			OR jsonb_typeof(l.payload) IS DISTINCT FROM 'object'
			OR l.payload->'sequence' IS DISTINCT FROM to_jsonb(l.seq)
			OR COALESCE(l.payload#>>'{context,runId}', '') NOT IN ('', l.run_id)
			OR COALESCE(l.payload#>>'{context,projectId}', '') NOT IN ('', $1)
	) OR EXISTS (
		SELECT 1 FROM mantis_execution.run_telemetry t JOIN mantis_execution.runs r ON r.id = t.run_id
		WHERE t.seq <= 0 OR r.telemetry_sequence IS NULL OR t.seq > r.telemetry_sequence
			OR jsonb_typeof(t.payload) IS DISTINCT FROM 'object'
			OR t.payload->'sequence' IS DISTINCT FROM to_jsonb(t.seq)
			OR t.payload->>'runId' IS DISTINCT FROM t.run_id OR COALESCE(t.payload->>'id', '') = ''
			OR COALESCE(t.payload#>>'{context,runId}', '') NOT IN ('', t.run_id)
			OR COALESCE(t.payload#>>'{context,projectId}', '') NOT IN ('', $1)
	)`, projectID).Scan(&invalid)
	if err != nil {
		return postgresMigrationStageError("verify PostgreSQL reverse stage cursor scope", err)
	}
	if invalid {
		return errors.New("PostgreSQL reverse stage has a conflicting log or telemetry cursor or scope")
	}
	return nil
}

func postgresReverseStageJSONNumbers(value any) bool {
	switch item := value.(type) {
	case json.Number:
		digits := item.String()
		if strings.ContainsAny(digits, ".eE") {
			decimal, ok := new(big.Rat).SetString(digits)
			if !ok {
				return false
			}
			_, exact := decimal.Float64()
			return exact
		}
		if strings.HasPrefix(digits, "-") {
			_, err := strconv.ParseInt(digits, 10, 64)
			return err == nil
		}
		_, err := strconv.ParseUint(digits, 10, 64)
		return err == nil
	case []any:
		for _, value := range item {
			if !postgresReverseStageJSONNumbers(value) {
				return false
			}
		}
	case map[string]any:
		for _, value := range item {
			if !postgresReverseStageJSONNumbers(value) {
				return false
			}
		}
	}
	return true
}

func walkPostgresReverseStageRows(ctx context.Context, tx *sql.Tx, format string, visit func(PostgresMySQLReverseStageRow) error) error {
	relations := reverseManifestRelationsForFormat(format)
	if relations == nil {
		return errors.New("unsupported PostgreSQL reverse stage digest format")
	}
	for _, relation := range relations {
		fields := strings.Fields(relation.columns)
		_, err := walkPostgresReverseRelation(ctx, tx, relation, fields, true, true, func(values []any, body []byte) error {
			row, err := decodePostgresReverseStageRow(relation.name, fields, values, body)
			if err != nil {
				return err
			}
			return visit(row)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func decodePostgresReverseStageRow(table string, fields []string, values []any, body []byte) (PostgresMySQLReverseStageRow, error) {
	row := PostgresMySQLReverseStageRow{Table: table, Columns: make([]string, len(fields)), Values: values}
	for i, field := range fields {
		name, kind, _ := strings.Cut(field, ":")
		row.Columns[i] = name
		if values[i] == nil {
			continue
		}
		var err error
		switch kind {
		case "i":
			values[i], err = values[i].(json.Number).Int64()
		case "d":
			values[i], err = time.Parse(time.RFC3339Nano, values[i].(string))
		case "j":
			cell := values[i].([]any)
			switch len(cell) {
			case 0:
				values[i] = nil
			case 1:
				var packed []byte
				packed, err = json.Marshal(cell[0])
				values[i] = json.RawMessage(packed)
			default:
				err = errors.New("invalid JSON cell wrapper")
			}
		case "x":
			proof := values[i].([]any)
			digest := sha256.Sum256(body)
			if len(proof) != 2 || proof[0] != json.Number(strconv.Itoa(len(body))) || proof[1] != hex.EncodeToString(digest[:]) || body == nil {
				err = errors.New("binary body differs from its manifest hash or size")
			}
			values[i] = body
		}
		if err != nil {
			return PostgresMySQLReverseStageRow{}, fmt.Errorf("PostgreSQL reverse stage cannot transfer %s.%s: %w", table, name, err)
		}
	}
	return row, nil
}
