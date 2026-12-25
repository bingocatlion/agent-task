// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type mysqlReverseRelation struct {
	name       string
	fields     []string
	columns    []string
	kinds      []string
	key        []string
	insert     string
	selectRows string
	selectArgs []any
}

func mysqlReverseRelations() []mysqlReverseRelation {
	return mysqlReverseRelationsFor(reverseManifestRelations)
}

func mysqlReverseRelationsForDigest(format string) ([]mysqlReverseRelation, error) {
	manifest := reverseManifestRelationsForFormat(format)
	if manifest == nil {
		return nil, errors.New("unsupported PostgreSQL reverse migration digest format")
	}
	return mysqlReverseRelationsFor(manifest), nil
}

func mysqlReverseRelationsFor(manifest []reverseManifestRelation) []mysqlReverseRelation {
	relations := make([]mysqlReverseRelation, 0, len(manifest))
	for _, source := range manifest {
		relation := mysqlReverseRelation{name: source.name, fields: strings.Fields(source.columns)}
		var names, arguments, projections, order []string
		for _, field := range relation.fields {
			name, kind, _ := strings.Cut(field, ":")
			relColumn := quoteMySQLReverseName(name)
			relation.columns = append(relation.columns, name)
			relation.kinds = append(relation.kinds, kind)
			names = append(names, relColumn)
			argument, projection := "?", relColumn
			switch kind {
			case "s":
				projection = "CAST(" + relColumn + " AS BINARY)"
			case "j":
				argument = "CAST(? AS JSON)"
				projection = "CAST(" + relColumn + " AS CHAR CHARACTER SET utf8mb4)"
			case "d":
				projection = "DATE_FORMAT(" + relColumn + ", '%Y-%m-%dT%H:%i:%s.%fZ')"
			}
			arguments = append(arguments, argument)
			projections = append(projections, projection)
		}
		for _, term := range strings.Split(source.order, ",") {
			name := strings.Fields(term)[0]
			relation.key = append(relation.key, name)
			expression := quoteMySQLReverseName(name)
			if relation.kinds[slices.Index(relation.columns, name)] == "s" {
				expression = "CAST(" + expression + " AS BINARY)"
			}
			order = append(order, expression)
		}
		table := quoteMySQLReverseName(relation.name)
		relation.insert = "INSERT INTO " + table + " (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(arguments, ", ") + ")"
		relation.selectRows = "SELECT " + strings.Join(projections, ", ") + " FROM " + table + " ORDER BY " + strings.Join(order, ", ")
		relations = append(relations, relation)
	}
	return relations
}

func quoteMySQLReverseName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func checkMySQLReverseRowCatalog(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation) error {
	var strict, utf8mb4 bool
	if err := tx.QueryRowContext(ctx, `SELECT
		FIND_IN_SET('STRICT_ALL_TABLES', @@SESSION.sql_mode) > 0 OR FIND_IN_SET('STRICT_TRANS_TABLES', @@SESSION.sql_mode) > 0,
		@@SESSION.character_set_client = 'utf8mb4' AND @@SESSION.character_set_connection = 'utf8mb4'`).Scan(&strict, &utf8mb4); err != nil {
		return fmt.Errorf("read MySQL reverse session settings: %w", err)
	}
	if !strict || !utf8mb4 {
		return errors.New("MySQL reverse candidate requires strict SQL mode and a utf8mb4 connection")
	}
	for _, relation := range relations {
		if err := checkMySQLReverseRelation(ctx, tx, relation); err != nil {
			return err
		}
	}
	return nil
}

func checkMySQLReverseRelation(ctx context.Context, tx *sql.Tx, relation mysqlReverseRelation) error {
	var engine sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE'`, relation.name).Scan(&engine)
	if err != nil {
		return fmt.Errorf("read MySQL reverse relation %s: %w", relation.name, err)
	}
	if engine.String != "InnoDB" {
		return fmt.Errorf("MySQL reverse relation %s requires an InnoDB base table", relation.name)
	}
	rows, err := tx.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME,
		DATETIME_PRECISION, EXTRA FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, relation.name)
	if err != nil {
		return fmt.Errorf("read MySQL reverse columns for %s: %w", relation.name, err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var name, datatype, definition, extra string
		var charset sql.NullString
		var precision sql.NullInt64
		if err := rows.Scan(&name, &datatype, &definition, &charset, &precision, &extra); err != nil {
			return err
		}
		column := slices.Index(relation.columns, name)
		if column < 0 {
			if extra == "STORED GENERATED" && (relation.name == "run_logs" && name == "level" ||
				relation.name == "run_telemetry" && name == "adapter") {
				continue
			}
			return fmt.Errorf("MySQL reverse relation %s has an unsupported column %s", relation.name, name)
		}
		if strings.Contains(extra, "GENERATED") && extra != "DEFAULT_GENERATED" ||
			!compatibleMySQLReverseRelationColumn(relation.name, name, relation.kinds[column], datatype, definition, charset.String, precision.Int64) {
			return fmt.Errorf("MySQL reverse column %s.%s has incompatible type %s", relation.name, name, definition)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	if count != len(relation.columns) {
		return fmt.Errorf("MySQL reverse relation %s lacks one or more manifest columns", relation.name)
	}
	var key string
	var full bool
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX), ''),
		COUNT(*) = COUNT(CASE WHEN SUB_PART IS NULL THEN 1 END)
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY'`,
		relation.name).Scan(&key, &full)
	if err != nil {
		return err
	}
	if !full || key != strings.Join(relation.key, ",") {
		return fmt.Errorf("MySQL reverse relation %s has an incompatible primary key", relation.name)
	}
	return nil
}

func compatibleMySQLReverseRelationColumn(table, column, kind, datatype, definition, charset string, precision int64) bool {
	if table == "runner_task_events" && column == "ts_exact_utc" {
		return kind == "s" && definition == "varchar(30)" && charset == "ascii"
	}
	// These ordinary SQL tables retain the base schema's milliseconds. Their
	// frozen snapshot encodes the stored time exactly at either precision.
	if kind == "d" && datatype == "datetime" && precision == 3 {
		switch table {
		case "repositories":
			return column == "created_at" || column == "updated_at"
		case "mr_delivery_states":
			return slices.Contains([]string{"merged_at", "checked_at", "created_at", "updated_at"}, column)
		case "insight_sources":
			return column == "expires_at" || column == "revoked_at"
		case "insight_executions":
			return column == "finished_at" || column == "received_at"
		case "run_asset_pins":
			return column == "created_at"
		case "engine_instances":
			return column == "heartbeat_at" || column == "lease_until"
		case "run_workspace_checkpoints":
			return slices.Contains([]string{"save_retry_at", "last_used_at", "saved_at", "lease_until", "lease_renewed_at", "restore_started", "released_at"}, column)
		case "run_workspace_checkpoint_chunks":
			return column == "created_at"
		case "runner_tasks":
			return column == "lease_until" || column == "created_at" || column == "updated_at"
		}
	}
	return compatibleMySQLReverseColumn(kind, datatype, definition, charset, precision)
}

func compatibleMySQLReverseColumn(kind, datatype, definition, charset string, precision int64) bool {
	switch kind {
	case "s":
		return charset == "utf8mb4" && slices.Contains([]string{"varchar", "tinytext", "text", "mediumtext", "longtext"}, datatype)
	case "i":
		return !strings.Contains(definition, "unsigned") && slices.Contains([]string{"tinyint", "smallint", "mediumint", "int", "bigint"}, datatype)
	case "b":
		return definition == "tinyint(1)"
	case "d":
		return datatype == "datetime" && precision == 6
	case "j":
		return datatype == "json"
	case "x":
		return slices.Contains([]string{"tinyblob", "blob", "mediumblob", "longblob"}, datatype)
	default:
		return false
	}
}

func insertMySQLReverseRow(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation, row MySQLReverseStageRow) error {
	index := slices.IndexFunc(relations, func(relation mysqlReverseRelation) bool { return relation.name == row.Table })
	if index < 0 || !slices.Equal(relations[index].columns, row.Columns) || len(row.Values) != len(row.Columns) {
		return errors.New("MySQL reverse candidate received a row outside the manifest")
	}
	relation := relations[index]
	args := make([]any, len(row.Values))
	for i, value := range row.Values {
		if value == nil {
			continue
		}
		var valid bool
		switch relation.kinds[i] {
		case "s":
			args[i], valid = value.(string)
		case "i":
			args[i], valid = value.(int64)
		case "b":
			args[i], valid = value.(bool)
		case "d":
			var instant time.Time
			instant, valid = value.(time.Time)
			valid = valid && instant.Nanosecond()%1000 == 0
			args[i] = instant.UTC().Format("2006-01-02 15:04:05.000000")
		case "j":
			var payload json.RawMessage
			payload, valid = value.(json.RawMessage)
			valid = valid && json.Valid(payload)
			args[i] = string(payload)
		case "x":
			args[i], valid = value.([]byte)
		}
		if !valid {
			return fmt.Errorf("MySQL reverse candidate received an incompatible %s.%s value", row.Table, row.Columns[i])
		}
	}
	result, err := tx.ExecContext(ctx, relation.insert, args...)
	if err != nil {
		return fmt.Errorf("insert MySQL reverse relation %s: %w", row.Table, err)
	}
	if inserted, err := result.RowsAffected(); err != nil || inserted != 1 {
		return fmt.Errorf("MySQL reverse insert did not write exactly one %s row", row.Table)
	}
	return nil
}

// digestMySQLReverseRows reads the whole dedicated candidate. Definition
// history is deliberately unfiltered here, so an extra row is detectable.
func digestMySQLReverseRows(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation, plan PostgresMySQLReversePlan) (string, map[string]int, error) {
	return digestMySQLReverseBoundRows(ctx, tx, relations, []string{plan.DigestFormat, plan.ProjectID, plan.BatchID,
		plan.OriginalSourceSHA256, plan.ForwardStagedTargetSHA256})
}

func digestMySQLReverseBoundRows(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation, binding []string) (string, map[string]int, error) {
	digest := sha256.New()
	records := json.NewEncoder(digest)
	if err := records.Encode(binding); err != nil {
		return "", nil, err
	}
	counts := make(map[string]int, len(relations))
	for _, relation := range relations {
		if err := records.Encode([]any{relation.name, relation.fields}); err != nil {
			return "", nil, err
		}
		count, err := digestMySQLReverseRelation(ctx, tx, relation, records)
		if err != nil {
			return "", nil, err
		}
		counts[relation.name] = count
	}
	return hex.EncodeToString(digest.Sum(nil)), counts, nil
}

func digestMySQLReverseRelation(ctx context.Context, tx *sql.Tx, relation mysqlReverseRelation, records *json.Encoder) (int, error) {
	rows, err := tx.QueryContext(ctx, relation.selectRows, relation.selectArgs...)
	if err != nil {
		return 0, fmt.Errorf("read MySQL reverse relation %s: %w", relation.name, err)
	}
	defer rows.Close()
	dest := make([]any, len(relation.columns))
	for i, kind := range relation.kinds {
		if kind == "i" || kind == "b" {
			dest[i] = new(sql.NullInt64)
		} else {
			dest[i] = new([]byte)
		}
	}
	values := make([]any, len(dest))
	count := 0
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return 0, fmt.Errorf("scan MySQL reverse relation %s: %w", relation.name, err)
		}
		for i, kind := range relation.kinds {
			value, err := decodeMySQLReverseCell(kind, dest[i])
			if err != nil {
				return 0, fmt.Errorf("read back MySQL reverse cell %s.%s: %w", relation.name, relation.columns[i], err)
			}
			field := relation.name + "." + relation.columns[i]
			if text, ok := value.(string); ok && kind == "s" {
				if err := checkMySQLReverseStageText(field, text); err != nil {
					return 0, err
				}
			} else if err := normalizeReversePortableJSON(field, &value); err != nil {
				return 0, err
			}
			values[i] = value
		}
		if err := records.Encode(values); err != nil {
			return 0, err
		}
		count++
	}
	return count, rows.Err()
}

func decodeMySQLReverseCell(kind string, source any) (any, error) {
	if kind == "i" || kind == "b" {
		number := source.(*sql.NullInt64)
		if !number.Valid {
			return nil, nil
		}
		if kind == "i" {
			return number.Int64, nil
		}
		if number.Int64 != 0 && number.Int64 != 1 {
			return nil, errors.New("invalid stored boolean")
		}
		return number.Int64 == 1, nil
	}
	raw := *source.(*[]byte)
	switch kind {
	case "j":
		if raw == nil {
			return []any{}, nil
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return nil, errors.New("invalid stored JSON document")
		}
		if err := normalizeMySQLReverseExponents(&value); err != nil {
			return nil, err
		}
		return []any{value}, nil
	case "x":
		if raw == nil {
			return []any{nil, nil}, nil
		}
		digest := sha256.Sum256(raw)
		return []any{len(raw), hex.EncodeToString(digest[:])}, nil
	case "d":
		if raw == nil {
			return nil, nil
		}
		instant, err := time.Parse(time.RFC3339Nano, string(raw))
		if err != nil || instant.Year() < 1000 {
			return nil, errors.New("invalid stored UTC datetime")
		}
		return string(raw), nil
	default:
		if raw == nil {
			return nil, nil
		}
		return string(raw), nil
	}
}

func checkMySQLReverseStageText(field, value string) error {
	// Runner event data is restored only to MySQL, which preserves a NUL
	// in a utf8mb4 text cell just as the native transcript does.
	if field == "runner_task_events.data" && utf8.ValidString(value) {
		return nil
	}
	return checkMySQLMigrationText(field, value)
}

func normalizeMySQLReverseExponents(value *any) error {
	switch item := (*value).(type) {
	case json.Number:
		text := strings.ToLower(item.String())
		mantissa, exponent, found := strings.Cut(text, "e")
		if !found {
			return nil
		}
		power, err := strconv.Atoi(exponent)
		if err != nil || power < -1200 || power > 1200 {
			return errors.New("invalid stored JSON exponent")
		}
		decimal, ok := new(big.Rat).SetString(text)
		if !ok {
			return errors.New("invalid stored JSON number")
		}
		_, fraction, _ := strings.Cut(mantissa, ".")
		*value = json.Number(decimal.FloatString(max(0, len(fraction)-power)))
	case []any:
		for i := range item {
			if err := normalizeMySQLReverseExponents(&item[i]); err != nil {
				return err
			}
		}
	case map[string]any:
		for key, child := range item {
			if err := normalizeMySQLReverseExponents(&child); err != nil {
				return err
			}
			item[key] = child
		}
	}
	return nil
}
