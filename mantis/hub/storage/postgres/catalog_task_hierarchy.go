// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

func checkTaskHierarchyCatalog(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"task_hierarchy"}); err != nil {
		return err
	}
	var keys, parentIndex, triggers, fence bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=4 FROM pg_constraint WHERE conrelid='mantis.task_hierarchy'::regclass AND convalidated AND (
			(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, child_task_id)') OR
			(conname='task_hierarchy_child_fk' AND contype='f' AND confrelid='mantis.tasks'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, child_task_id) REFERENCES %tasks(tenant_id, project_id, id) ON DELETE CASCADE') OR
			(conname='task_hierarchy_parent_fk' AND contype='f' AND confrelid='mantis.tasks'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, parent_task_id) REFERENCES %tasks(tenant_id, project_id, id) ON DELETE CASCADE') OR
			(conname='task_hierarchy_not_self' AND contype='c'
				AND pg_get_constraintdef(oid)='CHECK ((child_task_id <> parent_task_id))'))),
		EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.task_hierarchy_parent')
			AND indrelid='mantis.task_hierarchy'::regclass AND indisvalid AND indisready AND indpred IS NULL
			AND pg_get_indexdef(indexrelid) LIKE '% USING btree (tenant_id, project_id, parent_task_id, child_task_id)'),
		(SELECT count(*)=2 FROM pg_trigger WHERE tgrelid='mantis.task_hierarchy'::regclass AND tgenabled='O' AND (
			(tgname='task_hierarchy_reject_cycle' AND tgtype=4 AND tgnewtable='inserted_task_hierarchy'
				AND tgfoid='mantis.check_task_hierarchy_insert()'::regprocedure) OR
			(tgname='task_hierarchy_immutable' AND tgtype=18 AND
				tgfoid='mantis.reject_task_hierarchy_update()'::regprocedure))),
		EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.tasks'::regclass AND tgname='mantis_staged_write_fence')
			= EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.task_hierarchy'::regclass AND tgname='mantis_staged_write_fence'
				AND tgfoid='mantis.block_staged_cutover_write()'::regprocedure AND tgenabled='O' AND tgtype=62)`).
		Scan(&keys, &parentIndex, &triggers, &fence)
	if err != nil {
		return err
	}
	if !keys || !parentIndex || !triggers || !fence {
		return errors.New("PostgreSQL task hierarchy authority, indexes or fences differ from the migration catalog")
	}
	return nil
}
