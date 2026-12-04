// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var cutoverMemorySeals = map[string]map[string][]string{
	"memory_entries": {"body": {"memory", "scope", "task_id", "owner_id", "memory_key", "version"}},
	"memory_file_conflicts": {
		"incoming_body": {"memory-file-candidate", "machine", "logical_path", "id", "base_version", "observed_version", "incoming_digest"},
	},
}

func (s *Schema) stageCutoverMemory(ctx context.Context, tx pgx.Tx, tenant string, tables []storage.CutoverTable,
	copied map[string]int64, augment bool) (bool, error) {
	missing := make([]storage.CutoverTable, 0, len(tables))
	protected := []string{"plan_content_keys", "memory_search_outbox", "memory_search_projection"}
	for _, table := range tables {
		if _, exists := copied[table.Name]; !exists {
			missing = append(missing, table)
			protected = append(protected, table.Name)
		}
	}
	if len(missing) == 0 {
		return false, nil
	}
	if augment {
		for _, relation := range protected {
			if err := toggleCutoverTrigger(ctx, tx, relation, stagedWriteFence, false); err != nil {
				return false, err
			}
		}
	}
	for _, table := range missing {
		if err := s.importCutoverMemoryTable(ctx, tx, tenant, table, copied); err != nil {
			return false, fmt.Errorf("copy %s: %w", table.Name, cutoverDatabaseError(err))
		}
	}
	count, err := s.rebuildCutoverMemorySearch(ctx, tx, tenant)
	if err != nil {
		return false, fmt.Errorf("rebuild memory search: %w", cutoverDatabaseError(err))
	}
	copied["memory_search_projection"] = count
	if augment {
		for _, relation := range protected {
			if err := toggleCutoverTrigger(ctx, tx, relation, stagedWriteFence, true); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

func (s *Schema) importCutoverMemoryTable(ctx context.Context, tx pgx.Tx, tenant string, table storage.CutoverTable,
	copied map[string]int64) error {
	seals, encrypted := cutoverMemorySeals[table.Name]
	if !encrypted {
		return importCutoverProjection(ctx, tx, table, copied, false)
	}
	rows, err := table.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	count, err := s.writeCutoverContentRows(ctx, tx, tenant, table, rows, seals)
	if err != nil {
		return err
	}
	copied[table.Name] = count
	return rows.Close()
}

func (s *Schema) rebuildCutoverMemorySearch(ctx context.Context, tx pgx.Tx, tenant string) (int64, error) {
	rows, err := tx.Query(ctx, `SELECT DISTINCT project_id FROM mantis.memory_search_outbox WHERE tenant_id=$1`, tenant)
	if err != nil {
		return 0, err
	}
	projects, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	for _, project := range projects {
		if err := s.projectCutoverMemorySearch(ctx, tx, storage.ProjectKey{Tenant: tenant, Project: project}); err != nil {
			return 0, err
		}
	}
	var count int64
	err = tx.QueryRow(ctx, `SELECT count(*) FROM mantis.memory_search_projection WHERE tenant_id=$1`, tenant).Scan(&count)
	return count, err
}

func (s *Schema) projectCutoverMemorySearch(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) error {
	keys, err := s.runtimePlanKeys(ctx, tx, key, false)
	if err != nil {
		return err
	}
	secret, err := keys.keyring.MemorySearchKey(keys.scope, keys.project)
	if err != nil {
		return err
	}
	for {
		count, err := projectMemorySearchBatch(ctx, tx, key, keys, secret)
		if err != nil || count < memorySearchBatchSize {
			return err
		}
	}
}
