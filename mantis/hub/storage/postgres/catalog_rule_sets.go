// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

func checkLegacyRulePublishReceipts(ctx context.Context, db catalog) error {
	var key, reference, owner, kind bool
	err := db.QueryRow(ctx, `SELECT
		COALESCE(bool_or(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, slug, principal_id, kind, request_id)'),false),
		COALESCE(bool_or(contype='f' AND confrelid='mantis.tenants'::regclass AND
			pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id) REFERENCES %tenants(id)'),false),
		COALESCE(bool_or(contype='c' AND conname='legacy_rule_receipts_owner' AND pg_get_expr(conbin,conrelid)=$$(principal_id = '@owner'::text)$$),false),
		COALESCE(bool_or(contype='c' AND conname='legacy_rule_receipts_kind' AND pg_get_expr(conbin,conrelid)=$$(kind = 'legacy-rule-publish'::text)$$),false)
		FROM pg_constraint WHERE conrelid='mantis.legacy_rule_publish_receipts'::regclass AND convalidated`).Scan(&key, &reference, &owner, &kind)
	if err != nil {
		return err
	}
	if !key || !reference || !owner || !kind {
		return errors.New("PostgreSQL legacy rule publication receipt constraints differ from the contract")
	}
	return nil
}

func checkRuleCatalogReceipts(ctx context.Context, db catalog) error {
	var key, reference, kinds bool
	err := db.QueryRow(ctx, `SELECT
		COALESCE(bool_or(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, slug, principal_id, kind, request_id)'),false),
		COALESCE(bool_or(contype='f' AND confrelid='mantis.rule_sets'::regclass AND
			pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, slug) REFERENCES %rule_sets(tenant_id, slug)'),false),
		COALESCE(bool_or(contype='c' AND conname='rule_catalog_receipts_kind' AND
			pg_get_expr(conbin,conrelid)=$$(kind = ANY (ARRAY['rule-set-create'::text, 'rule-draft-write'::text]))$$),false)
		FROM pg_constraint WHERE conrelid='mantis.rule_catalog_receipts'::regclass AND convalidated`).Scan(&key, &reference, &kinds)
	if err != nil {
		return err
	}
	if !key || !reference || !kinds {
		return errors.New("PostgreSQL rule catalog receipt constraints differ from the contract")
	}
	return nil
}

func checkRuleSetReleases(ctx context.Context, db catalog) error {
	var keys, references, index bool
	err := db.QueryRow(ctx, `WITH expected_keys(relation,kind,definition) AS (VALUES
		('mantis.rule_sets'::regclass,'p','PRIMARY KEY (tenant_id, slug)'),
		('mantis.rule_file_versions'::regclass,'p','PRIMARY KEY (tenant_id, slug, logical_path, target, selector, version)'),
		('mantis.rule_set_releases'::regclass,'p','PRIMARY KEY (tenant_id, slug, release)'),
		('mantis.rule_set_releases'::regclass,'u','UNIQUE (tenant_id, slug, request_id)'),
		('mantis.rule_set_release_files'::regclass,'p','PRIMARY KEY (tenant_id, slug, release, logical_path, target, selector)'),
		('mantis.project_rule_sets'::regclass,'p','PRIMARY KEY (tenant_id, project_id, repository_id, slug)')
	), expected_refs(relation,reference,name,definition) AS (VALUES
		('mantis.rule_set_release_files'::regclass,'mantis.rule_set_releases'::regclass,'rule_release_files_release_fk',
			'FOREIGN KEY (tenant_id, slug, release) REFERENCES %rule_set_releases(tenant_id, slug, release)'),
		('mantis.rule_set_release_files'::regclass,'mantis.rule_file_versions'::regclass,'rule_release_files_revision_fk',
			'FOREIGN KEY (tenant_id, slug, logical_path, target, selector, version) REFERENCES %rule_file_versions(tenant_id, slug, logical_path, target, selector, version)'),
		('mantis.project_rule_sets'::regclass,'mantis.rule_set_releases'::regclass,'project_rule_sets_pin_fk',
			'FOREIGN KEY (tenant_id, slug, pinned_release) REFERENCES %rule_set_releases(tenant_id, slug, release)'),
		('mantis.project_rule_sets'::regclass,'mantis.repository_bindings'::regclass,'project_rule_sets_repository_fk',
			'FOREIGN KEY (tenant_id, project_id, bound_repo) REFERENCES %repository_bindings(tenant_id, project_id, id)')
	)
	SELECT
		NOT EXISTS(SELECT 1 FROM expected_keys e WHERE NOT EXISTS (SELECT 1 FROM pg_constraint c
			WHERE c.conrelid=e.relation AND c.contype=e.kind::"char" AND c.convalidated AND pg_get_constraintdef(c.oid)=e.definition)),
		NOT EXISTS(SELECT 1 FROM expected_refs e WHERE NOT EXISTS (SELECT 1 FROM pg_constraint c
			WHERE c.conrelid=e.relation AND c.confrelid=e.reference AND c.conname=e.name AND c.contype='f'
			AND c.convalidated AND pg_get_constraintdef(c.oid) LIKE e.definition)),
		EXISTS(SELECT 1 FROM pg_index i WHERE i.indexrelid=to_regclass('mantis.project_rule_sets_follow_idx')
			AND i.indrelid='mantis.project_rule_sets'::regclass AND i.indisvalid AND i.indisready
			AND pg_get_indexdef(i.indexrelid,1,true)='tenant_id' AND pg_get_indexdef(i.indexrelid,2,true)='slug'
			AND pg_get_indexdef(i.indexrelid,3,true)='project_id' AND pg_get_expr(i.indpred,i.indrelid)='(pinned_release IS NULL)')`).Scan(&keys, &references, &index)
	if err != nil {
		return err
	}
	if !keys || !references || !index {
		return errors.New("PostgreSQL rule set release keys, frozen revision references, or follow index differ from the contract")
	}
	return nil
}

func checkRuleDelegation(ctx context.Context, db catalog) error {
	var keys, refs, variables bool
	err := db.QueryRow(ctx, `WITH expected_refs(relation,reference,name,definition) AS (VALUES
		('mantis.rule_grants'::regclass,'mantis.agent_tokens'::regclass,'rule_grants_token_fk',
			'FOREIGN KEY (tenant_id, token_id) REFERENCES %agent_tokens(tenant_id, token_id) ON DELETE CASCADE'),
		('mantis.rule_grants'::regclass,'mantis.projects'::regclass,'rule_grants_project_fk',
			'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)'),
		('mantis.rule_grants'::regclass,'mantis.rule_sets'::regclass,'rule_grants_set_fk',
			'FOREIGN KEY (tenant_id, rule_set_slug) REFERENCES %rule_sets(tenant_id, slug)'),
		('mantis.project_rule_overrides'::regclass,'mantis.projects'::regclass,'project_rule_overrides_project_fk',
			'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)'),
		('mantis.project_rule_overrides'::regclass,'mantis.repository_bindings'::regclass,'project_rule_overrides_repo_fk',
			'FOREIGN KEY (tenant_id, project_id, bound_repo) REFERENCES %repository_bindings(tenant_id, project_id, id)')
	)
	SELECT
		(SELECT count(*)=2 FROM pg_constraint WHERE contype='p' AND convalidated AND (
			(conrelid='mantis.rule_grants'::regclass AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, token_id, project_id, resource, resource_id, action, channel)')
			OR (conrelid='mantis.project_rule_overrides'::regclass AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, repository_id, logical_path, target)'))),
		NOT EXISTS(SELECT 1 FROM expected_refs e WHERE NOT EXISTS (SELECT 1 FROM pg_constraint c
			WHERE c.conrelid=e.relation AND c.confrelid=e.reference AND c.conname=e.name AND c.contype='f'
				AND c.convalidated AND pg_get_constraintdef(c.oid) LIKE e.definition)),
		(SELECT count(*)=3 FROM pg_attribute WHERE attrelid='mantis.projects'::regclass AND attnotnull AND NOT attisdropped
			AND ((attname='rule_display_name' AND atttypid='bytea'::regtype) OR (attname='rule_variables' AND atttypid='text'::regtype)
				OR (attname='rule_variables_revision' AND atttypid='integer'::regtype)))`).Scan(&keys, &refs, &variables)
	if err != nil {
		return err
	}
	if !keys || !refs || !variables {
		return errors.New("PostgreSQL rule delegation keys, credential references, or template variables differ from the contract")
	}
	return nil
}

func checkRuleWorkspaceReceipts(ctx context.Context, db catalog) error {
	var identity, refs, indexes bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.rule_sync_states'::regclass AND contype='p' AND convalidated
			AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, repository_id, principal_id, machine, workspace_id, target)'),
		(SELECT count(*)=3 FROM pg_constraint WHERE conrelid='mantis.rule_sync_states'::regclass AND contype='f' AND convalidated AND (
			(conname='rule_sync_states_project_fk' AND confrelid='mantis.projects'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)')
			OR (conname='rule_sync_states_principal_fk' AND confrelid='mantis.agents'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, principal_id) REFERENCES %agents(tenant_id, id)')
			OR (conname='rule_sync_states_repo_fk' AND confrelid='mantis.repository_bindings'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, bound_repo) REFERENCES %repository_bindings(tenant_id, project_id, id)'))),
		(SELECT count(*)=2 FROM pg_index i WHERE i.indrelid='mantis.rule_sync_states'::regclass AND i.indisready AND i.indisvalid
			AND i.indpred IS NULL AND pg_get_indexdef(i.indexrelid,1,true)='tenant_id' AND pg_get_indexdef(i.indexrelid,2,true)='project_id'
			AND ((i.indexrelid=to_regclass('mantis.rule_sync_states_recent') AND i.indnkeyatts=3 AND pg_get_indexdef(i.indexrelid,3,true)='synced_at')
				OR (i.indexrelid=to_regclass('mantis.rule_sync_states_recent_principal') AND i.indnkeyatts=4
					AND pg_get_indexdef(i.indexrelid,3,true)='principal_id' AND pg_get_indexdef(i.indexrelid,4,true)='synced_at')))`).Scan(&identity, &refs, &indexes)
	if err != nil {
		return err
	}
	if !identity || !refs || !indexes {
		return errors.New("PostgreSQL workspace rule receipt keys, scope references, or recent indexes differ from the contract")
	}
	return nil
}
