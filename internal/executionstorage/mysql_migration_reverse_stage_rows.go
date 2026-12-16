// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"
	"unicode/utf8"
)

// MySQLReverseStageRow carries typed values in the shared MySQL column order.
// SQL NULL is nil, JSON null is json.RawMessage("null"), and binary is []byte.
type MySQLReverseStageRow struct {
	Table   string
	Columns []string
	Values  []any
}

// NewMySQLReverseStageRow validates a complete row for the existing MySQL
// staging codec. A database readback is still required before authorization.
func NewMySQLReverseStageRow(table string, cells map[string]any) (MySQLReverseStageRow, error) {
	return newMySQLReverseStageRow(mysqlReverseRelations(), table, cells)
}

// NewMySQLReverseStageRowForFormat validates a complete row for the MongoDB reverse manifest.
func NewMySQLReverseStageRowForFormat(format int, table string, cells map[string]any) (MySQLReverseStageRow, error) {
	relations, err := mysqlMongoReverseRelationsForFormat(format)
	if err != nil {
		return MySQLReverseStageRow{}, err
	}
	return newMySQLReverseStageRow(relations, table, cells)
}

func newMySQLReverseStageRow(relations []mysqlReverseRelation, table string, cells map[string]any) (MySQLReverseStageRow, error) {
	for _, relation := range relations {
		if relation.name != table {
			continue
		}
		row := MySQLReverseStageRow{Table: table, Columns: relation.columns, Values: make([]any, len(relation.columns))}
		if len(cells) != len(row.Columns) {
			return MySQLReverseStageRow{}, fmt.Errorf("MySQL reverse relation %s has an incomplete row", table)
		}
		for i, field := range row.Columns {
			value, ok := cells[field]
			if !ok {
				return MySQLReverseStageRow{}, fmt.Errorf("MySQL reverse relation %s lacks the %s cell", table, field)
			}
			if _, err := mysqlReverseManifestValue(table+"."+field, relation.kinds[i], value, true); err != nil {
				return MySQLReverseStageRow{}, err
			}
			row.Values[i] = value
		}
		return row, nil
	}
	return MySQLReverseStageRow{}, fmt.Errorf("unsupported MySQL reverse relation %s", table)
}

func readMySQLReverseBaseline(ctx context.Context, conn mysqlReverseQueries) ([]MySQLReverseStageRow, error) {
	var result []MySQLReverseStageRow
	for _, relation := range mysqlReverseRelations() {
		rows, err := readMySQLReverseBaselineRelation(ctx, conn, relation)
		if err != nil {
			return nil, err
		}
		result = append(result, rows...)
	}
	return result, nil
}

func readMySQLReverseBaselineRelation(ctx context.Context, conn mysqlReverseQueries, relation mysqlReverseRelation) ([]MySQLReverseStageRow, error) {
	var result []MySQLReverseStageRow
	err := visitMySQLReverseBaselineRelation(ctx, conn, relation, func(row MySQLReverseStageRow) error {
		result = append(result, row)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func visitMySQLReverseBaselineRelation(ctx context.Context, conn mysqlReverseQueries, relation mysqlReverseRelation, visit func(MySQLReverseStageRow) error) error {
	rows, err := conn.QueryContext(ctx, relation.selectRows, relation.selectArgs...)
	if err != nil {
		return fmt.Errorf("read frozen MySQL reverse relation %s: %w", relation.name, err)
	}
	defer rows.Close()
	for rows.Next() {
		dest := make([]any, len(relation.columns))
		for i, kind := range relation.kinds {
			if kind == "i" || kind == "b" {
				dest[i] = new(sql.NullInt64)
			} else {
				dest[i] = new([]byte)
			}
		}
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		row := MySQLReverseStageRow{Table: relation.name, Columns: slices.Clone(relation.columns), Values: make([]any, len(dest))}
		for i, kind := range relation.kinds {
			cell, err := decodeMySQLReverseBaselineCell(kind, dest[i])
			if err != nil {
				return fmt.Errorf("read frozen MySQL reverse cell %s.%s: %w", relation.name, relation.columns[i], err)
			}
			row.Values[i] = cell
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	return rows.Err()
}

func decodeMySQLReverseBaselineCell(kind string, value any) (any, error) {
	switch kind {
	case "i", "b", "s":
		return decodeMySQLReverseCell(kind, value)
	}
	raw := *value.(*[]byte)
	if raw == nil {
		return nil, nil
	}
	switch kind {
	case "d":
		return time.Parse(time.RFC3339Nano, string(raw))
	case "j":
		return json.RawMessage(raw), nil
	case "x":
		return raw, nil
	default:
		return nil, errors.New("unknown MySQL reverse column kind")
	}
}

// BindMySQLReverseStageRows sorts rows in the existing MySQL readback key order
// and commits their typed contents to the supplied source binding.
func BindMySQLReverseStageRows(binding []string, rows []MySQLReverseStageRow) (string, map[string]int, []MySQLReverseStageRow, error) {
	return bindMySQLReverseStageRows(mysqlReverseRelations(), binding, rows)
}

// BindMySQLReverseStageRowsForFormat binds the selected MongoDB reverse row manifest.
func BindMySQLReverseStageRowsForFormat(format int, binding []string, rows []MySQLReverseStageRow) (string, map[string]int, []MySQLReverseStageRow, error) {
	relations, err := mysqlMongoReverseRelationsForFormat(format)
	if err != nil {
		return "", nil, nil, err
	}
	return bindMySQLReverseStageRows(relations, binding, rows)
}

func bindMySQLReverseStageRows(relations []mysqlReverseRelation, binding []string, rows []MySQLReverseStageRow) (string, map[string]int, []MySQLReverseStageRow, error) {
	byRelation := make(map[string][]MySQLReverseStageRow)
	for _, row := range rows {
		byRelation[row.Table] = append(byRelation[row.Table], row)
	}
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	if err := writer.Encode(binding); err != nil {
		return "", nil, nil, err
	}
	counts := make(map[string]int)
	ordered := make([]MySQLReverseStageRow, 0, len(rows))
	for _, relation := range relations {
		group := byRelation[relation.name]
		delete(byRelation, relation.name)
		if err := writer.Encode([]any{relation.name, relation.fields}); err != nil {
			return "", nil, nil, err
		}
		if err := orderMySQLReverseStageGroup(relation, group); err != nil {
			return "", nil, nil, err
		}
		for _, row := range group {
			values := make([]any, len(row.Values))
			for i, value := range row.Values {
				normal, err := mysqlReverseManifestValue(relation.name+"."+row.Columns[i], relation.kinds[i], value, false)
				if err != nil {
					return "", nil, nil, err
				}
				values[i] = normal
			}
			if err := writer.Encode(values); err != nil {
				return "", nil, nil, err
			}
		}
		counts[relation.name] = len(group)
		ordered = append(ordered, group...)
	}
	if len(byRelation) != 0 {
		return "", nil, nil, errors.New("MySQL reverse source supplied a relation outside the shared row codec")
	}
	return hex.EncodeToString(digest.Sum(nil)), counts, ordered, nil
}

func orderMySQLReverseStageGroup(relation mysqlReverseRelation, group []MySQLReverseStageRow) error {
	keys := make([]int, 0, len(relation.key))
	for _, name := range relation.key {
		keys = append(keys, slices.Index(relation.columns, name))
	}
	for _, row := range group {
		if !slices.Equal(row.Columns, relation.columns) || len(row.Values) != len(row.Columns) {
			return fmt.Errorf("MySQL reverse relation %s row differs from the shared column manifest", relation.name)
		}
		for _, key := range keys {
			_, text := row.Values[key].(string)
			_, integer := row.Values[key].(int64)
			if relation.kinds[key] == "s" && !text || relation.kinds[key] == "i" && !integer {
				return fmt.Errorf("MySQL reverse relation %s has an invalid primary key", relation.name)
			}
		}
	}
	compare := func(a, b MySQLReverseStageRow) int {
		for _, key := range keys {
			var order int
			if relation.kinds[key] == "s" {
				order = cmp.Compare(a.Values[key].(string), b.Values[key].(string))
			} else {
				order = cmp.Compare(a.Values[key].(int64), b.Values[key].(int64))
			}
			if order != 0 {
				return order
			}
		}
		return 0
	}
	slices.SortFunc(group, compare)
	for i := 1; i < len(group); i++ {
		if compare(group[i-1], group[i]) == 0 {
			return fmt.Errorf("MySQL reverse relation %s repeats a primary key", relation.name)
		}
	}
	return nil
}

func mysqlReverseManifestValue(field, kind string, value any, native bool) (any, error) {
	if value == nil {
		switch kind {
		case "j":
			return []any{}, nil
		case "x":
			return []any{nil, nil}, nil
		default:
			return nil, nil
		}
	}
	switch v := value.(type) {
	case string:
		if kind == "s" {
			return v, checkMySQLReverseStageText(field, v)
		}
	case int64:
		if kind == "i" {
			return v, nil
		}
	case bool:
		if kind == "b" {
			return v, nil
		}
	case time.Time:
		if kind == "d" {
			instant := v.UTC()
			last := time.Date(9999, 12, 31, 23, 59, 59, 499999000, time.UTC)
			if instant.Year() >= 1000 && !instant.After(last) && instant.Nanosecond()%1000 == 0 {
				return instant.Format("2006-01-02T15:04:05.000000Z"), nil
			}
			return nil, fmt.Errorf("%s has no exact MySQL DATETIME(6) representation", field)
		}
	case []byte:
		if kind == "x" && v != nil {
			digest := sha256.Sum256(v)
			return []any{len(v), hex.EncodeToString(digest[:])}, nil
		}
	case json.RawMessage:
		if kind == "j" {
			decoder := json.NewDecoder(bytes.NewReader(v))
			decoder.UseNumber()
			var decoded any
			if err := decoder.Decode(&decoded); err != nil || decoder.Decode(new(any)) != io.EOF ||
				!utf8.Valid(v) || !mysqlMigrationJSONUnicode(v) {
				return nil, fmt.Errorf("%s has invalid MySQL JSON", field)
			}
			if native && !postgresReverseStageJSONNumbers(decoded) {
				return nil, fmt.Errorf("%s contains a JSON number without a proven exact MySQL representation", field)
			}
			if err := normalizeMySQLReverseExponents(&decoded); err != nil {
				return nil, err
			}
			if err := normalizeReversePortableJSON(field, &decoded); err != nil {
				return nil, err
			}
			return []any{decoded}, nil
		}
	}
	return nil, fmt.Errorf("%s has an incompatible MySQL reverse cell type", field)
}
