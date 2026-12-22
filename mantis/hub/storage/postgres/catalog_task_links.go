// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func checkTaskLinkCatalog(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"task_links"}); err != nil {
		return err
	}
	var constraints, generated, frozen bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=7 FROM pg_constraint WHERE conrelid='mantis.task_links'::regclass AND convalidated AND (
			(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, id)') OR
			(conname='task_links_source_fk' AND contype='f' AND confrelid='mantis.tasks'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, source_project_id, source_task_id) REFERENCES %tasks(tenant_id, project_id, id) ON DELETE CASCADE') OR
			(conname='task_links_target_fk' AND contype='f' AND confrelid='mantis.tasks'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, target_project_id, target_task_id) REFERENCES %tasks(tenant_id, project_id, id) ON DELETE CASCADE') OR
			(conname='task_links_creator_fk' AND contype='f' AND confrelid='mantis.agents'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, created_by) REFERENCES %agents(tenant_id, id)') OR
			(conname='task_links_deleter_fk' AND contype='f' AND confrelid='mantis.agents'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, deleted_by) REFERENCES %agents(tenant_id, id)') OR
			(conname IN ('task_links_two_projects','task_links_revision_lifecycle') AND contype='c'))),
		(SELECT count(*)=4 FROM pg_attribute WHERE attrelid='mantis.task_links'::regclass AND attgenerated='s'
			AND attname IN ('first_project','first_task','second_project','second_task')),
		EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.tasks'::regclass AND tgname='mantis_staged_write_fence')
			= EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.task_links'::regclass AND tgname='mantis_staged_write_fence'
				AND tgfoid='mantis.block_staged_cutover_write()'::regprocedure AND tgenabled='O' AND tgtype=62)`).
		Scan(&constraints, &generated, &frozen)
	if err != nil {
		return err
	}
	if !constraints || !generated || !frozen {
		return errors.New("PostgreSQL task link authority relations or cutover fence differ from the migration catalog")
	}
	expected := map[string]string{
		"task_links_active_pair":     `(tenant_id, first_project, first_task, second_project, second_task, relation)`,
		"task_links_source_activity": `(tenant_id, source_project_id, created_at DESC, id COLLATE "C" DESC)`,
		"task_links_target_activity": `(tenant_id, target_project_id, created_at DESC, id COLLATE "C" DESC)`,
		"task_links_source_task":     `(tenant_id, source_project_id, source_task_id, created_at DESC, id COLLATE "C" DESC)`,
		"task_links_target_task":     `(tenant_id, target_project_id, target_task_id, created_at DESC, id COLLATE "C" DESC)`,
	}
	rows, err := db.Query(ctx, `SELECT c.relname,pg_get_indexdef(c.oid),i.indisunique FROM pg_index i
		JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid='mantis.task_links'::regclass AND i.indisvalid AND i.indisready`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name, definition string
		var unique bool
		if err := rows.Scan(&name, &definition, &unique); err != nil {
			return err
		}
		keys, declared := expected[name]
		if !declared {
			continue
		}
		if unique != (name == "task_links_active_pair") ||
			!strings.HasSuffix(definition, ` USING btree `+keys+` WHERE (deleted_at IS NULL)`) {
			return errors.New("PostgreSQL task link index differs from the migration catalog")
		}
		delete(expected, name)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(expected) != 0 {
		return errors.New("PostgreSQL task link indexes are missing from the migration catalog")
	}
	return nil
}

// The record and its native receipts must travel together. Existing
// cross-engine return formats cannot preserve either yet.
func requireTaskLinkReturnSupport(ctx context.Context, tx pgx.Tx, version int) error {
	if version < taskLinksSchemaVersion {
		return nil
	}
	var present bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.task_links)
		OR EXISTS(SELECT 1 FROM mantis.command_receipts WHERE kind IN ($1,$2))`,
		storage.CreateTaskLinkCommand, storage.DeleteTaskLinkCommand).Scan(&present)
	if err == nil && present {
		return claimFault("CUTOVER_INCOMPLETE", "The destination does not yet support PostgreSQL cross-project task links and their original receipts.")
	}
	return err
}
