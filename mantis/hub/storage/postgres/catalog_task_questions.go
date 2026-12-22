// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

func checkTaskQuestionCatalog(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"session_instances", "task_questions"}); err != nil {
		return err
	}
	var keys, indexes bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=3 FROM pg_constraint WHERE contype='f' AND convalidated AND (
			(conrelid='mantis.session_instances'::regclass AND conname='session_instances_project_agent_fk'
			AND confrelid='mantis.project_grants'::regclass AND pg_get_constraintdef(oid)
				LIKE 'FOREIGN KEY (tenant_id, project_id, agent_id) REFERENCES %project_grants(tenant_id, project_id, agent_id)')
			OR (conrelid='mantis.task_questions'::regclass AND conname='task_questions_task_fk'
			AND confrelid='mantis.tasks'::regclass AND pg_get_constraintdef(oid)
				LIKE 'FOREIGN KEY (tenant_id, project_id, task_id) REFERENCES %tasks(tenant_id, project_id, id) ON DELETE CASCADE')
			OR (conrelid='mantis.task_questions'::regclass AND conname='task_questions_session_fk'
			AND confrelid='mantis.session_instances'::regclass AND pg_get_constraintdef(oid)
				LIKE 'FOREIGN KEY (tenant_id, project_id, author_id, session_id) REFERENCES %session_instances(tenant_id, project_id, agent_id, session_id)'))),
		(SELECT count(*)=3 FROM pg_index WHERE indisvalid AND indisready AND (
			(indexrelid=to_regclass('mantis.session_instances_root') AND indrelid='mantis.session_instances'::regclass
				AND indisunique AND pg_get_expr(indpred,indrelid)='(parent_agent_id IS NULL)')
			OR (indexrelid=to_regclass('mantis.task_questions_task') AND indrelid='mantis.task_questions'::regclass)
			OR (indexrelid=to_regclass('mantis.task_questions_inbox') AND indrelid='mantis.task_questions'::regclass
				AND pg_get_expr(indpred,indrelid)='(answered_at IS NULL)')))`).Scan(&keys, &indexes)
	if err == nil && (!keys || !indexes) {
		return errors.New("PostgreSQL session provenance and task question indexes differ from the migration catalog")
	}
	return err
}
