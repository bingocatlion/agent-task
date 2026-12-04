// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

func checkLegacyRules(ctx context.Context, db catalog) error {
	if err := checkCutoverTarget(ctx, db); err != nil {
		return err
	}
	var keys, references, types bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=2 FROM pg_constraint WHERE contype='p' AND convalidated AND
			((conrelid='mantis.rules'::regclass AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, slug, version)')
			OR (conrelid='mantis.rule_bindings'::regclass AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, slug)'))),
		(SELECT count(*)=3 FROM pg_constraint WHERE contype='f' AND convalidated AND
			((conrelid='mantis.rules'::regclass AND confrelid='mantis.tenants'::regclass
			    AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id) REFERENCES %tenants(id)')
			OR (conrelid='mantis.rule_bindings'::regclass AND confrelid='mantis.projects'::regclass
			    AND conname='legacy_rule_binding_project_fk'
			    AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)')
			OR (conrelid='mantis.rule_bindings'::regclass AND confrelid='mantis.rules'::regclass
			    AND conname='legacy_rule_binding_revision_fk'
			    AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, slug, version) REFERENCES %rules(tenant_id, slug, version)'))),
		(SELECT count(*)=4 FROM pg_attribute WHERE NOT attisdropped AND
			((attrelid='mantis.rules'::regclass AND attname='body' AND atttypid='bytea'::regtype)
			OR (attrelid='mantis.rules'::regclass AND attname='version' AND atttypid='int8'::regtype)
			OR (attrelid='mantis.rule_bindings'::regclass AND attname IN ('version','position') AND atttypid='int8'::regtype)))`).Scan(&keys, &references, &types)
	if err != nil {
		return err
	}
	if !keys || !references || !types {
		return errors.New("PostgreSQL legacy rule keys or references or column types do not match the migration catalog")
	}
	return nil
}
