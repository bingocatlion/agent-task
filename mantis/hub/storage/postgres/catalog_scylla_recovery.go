// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

// checkScyllaRecoveryTickets verifies migrated metadata and both revocation fences.
func checkScyllaRecoveryTickets(ctx context.Context, db catalog) error {
	var columns, constraints, triggers bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=4 FROM pg_attribute WHERE attrelid='mantis.task_lease_recoveries'::regclass AND NOT attisdropped AND (
			(attname='source_agent_id' AND atttypid='text'::regtype AND NOT attnotnull)
			OR (attname='source_grant_epoch' AND atttypid='bigint'::regtype AND NOT attnotnull)
			OR (attname='source_result' AND atttypid='jsonb'::regtype AND NOT attnotnull)
			OR (attname='source_revoked' AND atttypid='boolean'::regtype AND attnotnull))),
		(SELECT count(*)=2 FROM pg_constraint WHERE conrelid='mantis.task_lease_recoveries'::regclass AND convalidated AND (
			(conname='scylla_recovery_source_agent_fk' AND contype='f' AND confrelid='mantis.agents'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, source_agent_id) REFERENCES %agents(tenant_id, id)')
			OR (conname='scylla_recovery_source_shape' AND contype='c'
				AND pg_get_constraintdef(oid) LIKE '%source_grant_epoch > 0%consumed%claim_token%'))),
		(SELECT count(*)=2 FROM pg_trigger WHERE NOT tgisinternal AND tgenabled IN ('O','A') AND tgtype=17
			AND tgfoid=to_regprocedure('mantis.revoke_scylla_recovery_tickets()')::oid AND (
			(tgrelid='mantis.project_grants'::regclass AND tgname='revoke_scylla_recovery_grant'
				AND pg_get_triggerdef(oid) LIKE '%UPDATE OF enabled%old.enabled%NOT new.enabled%')
			OR (tgrelid='mantis.agents'::regclass AND tgname='revoke_scylla_recovery_agent'
				AND pg_get_triggerdef(oid) LIKE '%UPDATE OF disabled_at%old.disabled_at IS NULL%new.disabled_at IS NOT NULL%')))`).Scan(&columns, &constraints, &triggers)
	if err != nil {
		return err
	}
	if !columns || !constraints || !triggers {
		return errors.New("PostgreSQL ScyllaDB recovery metadata or revoke fences differ from the migration catalog")
	}
	return nil
}
