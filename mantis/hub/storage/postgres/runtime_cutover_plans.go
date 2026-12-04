// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var cutoverPlanSeals = map[string]map[string][]string{
	"plan_previews": {
		"payload": {"preview-source", "change_key", "id"},
		"view":    {"preview-view", "change_key", "id"},
		"result":  {"preview-result", "change_key", "id"},
	},
	"plan_stages":      {"manifest": {"manifest", "change_key", "id"}},
	"plan_stage_files": {"content": {"file", "change_key", "stage_id", "path"}},
	"plan_import_conflicts": {
		"message_ciphertext": {storage.PlanConflictMessageDomain, "change_key", "id", "phase", "source_id", "code"},
	},
}

func (s *Schema) stageCutoverPlans(ctx context.Context, tx pgx.Tx, tenant string, tables []storage.CutoverTable,
	copied map[string]int64, augment bool) (bool, error) {
	var changed bool
	for _, table := range tables {
		if _, exists := copied[table.Name]; exists {
			continue
		}
		if err := s.importCutoverPlanTable(ctx, tx, tenant, table, copied, augment); err != nil {
			return false, fmt.Errorf("copy %s: %w", table.Name, cutoverDatabaseError(err))
		}
		changed = true
	}
	return changed, nil
}

func (s *Schema) importCutoverPlanTable(ctx context.Context, tx pgx.Tx, tenant string, table storage.CutoverTable,
	copied map[string]int64, augment bool) error {
	protected := []string{table.Name, "plan_content_keys"}
	if table.Name == "plan_import_versions" {
		protected = []string{"plans"}
	}
	if augment {
		for _, relation := range protected {
			if err := toggleCutoverTrigger(ctx, tx, relation, stagedWriteFence, false); err != nil {
				return err
			}
		}
	}
	rows, err := table.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	count, err := s.writeCutoverPlanRows(ctx, tx, tenant, table, rows)
	if err != nil {
		return err
	}
	if augment {
		for _, relation := range protected {
			if err := toggleCutoverTrigger(ctx, tx, relation, stagedWriteFence, true); err != nil {
				return err
			}
		}
	}
	copied[table.Name] = count
	return rows.Close()
}

func (s *Schema) writeCutoverPlanRows(ctx context.Context, tx pgx.Tx, tenant string, table storage.CutoverTable, rows storage.CutoverRows) (int64, error) {
	var count int64
	if table.Name == "plan_import_versions" {
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				return count, err
			}
			set, err := tx.Exec(ctx, `UPDATE mantis.plans SET import_version=$4 WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3`, values...)
			if err != nil {
				return count, err
			}
			if set.RowsAffected() != 1 {
				return count, errors.New("the frozen import version has no matching plan")
			}
			count++
		}
		return count, rows.Err()
	}

	seals, known := cutoverPlanSeals[table.Name]
	if !known {
		return count, errors.New("unrecognized protected plan relation")
	}
	return s.writeCutoverContentRows(ctx, tx, tenant, table, rows, seals)
}

func (s *Schema) writeCutoverContentRows(ctx context.Context, tx pgx.Tx, tenant string, table storage.CutoverTable,
	rows storage.CutoverRows, seals map[string][]string) (int64, error) {
	var count int64
	positions := make(map[string]int, len(table.Columns))
	columns, params := make([]string, len(table.Columns)), make([]string, len(table.Columns))
	for i, name := range table.Columns {
		positions[name] = i
		columns[i], params[i] = pgx.Identifier{name}.Sanitize(), "$"+strconv.Itoa(i+1)
	}
	query := "INSERT INTO " + pgx.Identifier{"mantis", table.Name}.Sanitize() + "(" + strings.Join(columns, ",") + ") VALUES(" + strings.Join(params, ",") + ")"
	var keys runtimePlanKeys
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return count, err
		}
		key := storage.ProjectKey{Tenant: tenant, Project: values[positions["project_id"]].(string)}
		if keys.keyring == nil || keys.project != key.Project {
			keys, err = s.runtimePlanKeys(ctx, tx, key, true)
		}
		if err != nil {
			return count, err
		}
		for name, format := range seals {
			i := positions[name]
			body, exists := values[i].([]byte)
			if !exists {
				continue
			}
			binding := []string{format[0]}
			for _, coordinate := range format[1:] {
				binding = append(binding, fmt.Sprint(values[positions[coordinate]]))
			}
			values[i], err = keys.seal(body, binding...)
			clear(body)
			if err != nil {
				return count, err
			}
		}
		if _, err := tx.Exec(ctx, query, values...); err != nil {
			return count, err
		}
		count++
	}
	return count, rows.Err()
}
