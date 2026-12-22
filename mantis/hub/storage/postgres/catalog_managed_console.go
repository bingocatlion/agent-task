// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

func checkManagedConsoleCatalog(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"managed_console_sessions"}); err != nil {
		return err
	}
	var keys, accountIndex, binding, fence bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=5 FROM pg_constraint WHERE conrelid='mantis.managed_console_sessions'::regclass AND convalidated AND (
			(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, agent_id)') OR
			(conname='managed_console_instance_fk' AND confrelid='mantis.session_instances'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, agent_id, session_id) REFERENCES %session_instances(tenant_id, project_id, agent_id, session_id)') OR
			(conname='managed_console_sponsor_grant_fk' AND confrelid='mantis.project_grants'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, sponsor_agent_id) REFERENCES %project_grants(tenant_id, project_id, agent_id)') OR
			(conname='managed_console_sponsor_token_fk' AND confrelid='mantis.agent_tokens'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, sponsor_token_id) REFERENCES %agent_tokens(tenant_id, token_id)') OR
			(conname='managed_console_coordinates' AND contype='c'
				AND pg_get_constraintdef(oid) LIKE '%account_id > 0%agent_id <> sponsor_agent_id%sponsor_grant_version > 0%'))),
		EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.managed_console_account')
			AND indrelid='mantis.managed_console_sessions'::regclass AND indisvalid AND indisready AND indpred IS NULL
			AND pg_get_indexdef(indexrelid) LIKE '% USING btree (tenant_id, project_id, account_id, agent_id COLLATE "C")'),
		EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.managed_console_sessions'::regclass AND tgenabled='O'
			AND tgname='managed_console_account_binding' AND tgtype=7
			AND tgfoid=to_regprocedure('mantis.check_managed_console_binding()')),
		EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.tasks'::regclass AND tgname='mantis_staged_write_fence')
			= EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.managed_console_sessions'::regclass
				AND tgname='mantis_staged_write_fence' AND tgfoid='mantis.block_staged_cutover_write()'::regprocedure
				AND tgenabled='O' AND tgtype=62)`).Scan(&keys, &accountIndex, &binding, &fence)
	if err != nil {
		return err
	}
	if !keys || !accountIndex || !binding || !fence {
		return errors.New("PostgreSQL managed console authority, indexes or fences differ from the migration catalog")
	}
	return nil
}
