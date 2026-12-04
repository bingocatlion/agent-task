// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

// checkScyllaCredentialProvenance verifies durable source links and any active stage fence.
func checkScyllaCredentialProvenance(ctx context.Context, db catalog) error {
	var relations bool
	err := db.QueryRow(ctx, `SELECT count(*)=4 FROM pg_constraint
		WHERE conrelid='mantis.scylla_task_credential_provenance'::regclass AND convalidated AND (
			(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, task_id, submission_revision, kind)')
			OR (contype='f' AND conname='scylla_task_provenance_task_fk' AND confrelid='mantis.tasks'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, task_id) REFERENCES %tasks(tenant_id, project_id, id)')
			OR (contype='f' AND conname='scylla_task_provenance_token_fk' AND confrelid='mantis.agent_tokens'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, token_id) REFERENCES %agent_tokens(tenant_id, token_id)')
			OR (contype='c' AND conname='scylla_task_provenance_kind_check'
				AND pg_get_constraintdef(oid) LIKE '%submission%valid_until IS NULL%rework%valid_until IS NOT NULL%'))`).Scan(&relations)
	if err != nil {
		return err
	}
	if !relations {
		return errors.New("PostgreSQL ScyllaDB task credential provenance differs from the migration catalog")
	}
	var seal bool
	err = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute
		WHERE attrelid='mantis.cutover_target_stage'::regclass AND attname='scylla_seal'
			AND atttypid='jsonb'::regtype AND NOT attisdropped)
		AND EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_target_stage'::regclass
			AND conname='scylla_activation_seal_check' AND convalidated AND contype='c'
			AND pg_get_constraintdef(oid) LIKE '%scylla_seal IS NULL%activated_at IS NULL%jsonb_typeof(scylla_seal)%')`).Scan(&seal)
	if err != nil {
		return err
	}
	if !seal {
		return errors.New("PostgreSQL ScyllaDB activation seal differs from the migration catalog")
	}
	return checkCutoverTarget(ctx, db)
}
