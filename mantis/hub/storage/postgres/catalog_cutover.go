// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

func checkCutoverTarget(ctx context.Context, db catalog) error {
	var function, fences bool
	err := db.QueryRow(ctx, `WITH protected AS (SELECT c.oid`+cutoverRelations+`),
		staged AS (SELECT EXISTS(SELECT 1 FROM mantis.cutover_target_stage s
			WHERE to_jsonb(s)->>'activated_at' IS NULL OR to_jsonb(s)->>'return_phase'='frozen'
			OR (to_jsonb(s)->>'mongo_seal' IS NOT NULL AND to_jsonb(s)->>'activated_target_id' IS DISTINCT FROM to_jsonb(s)->>'target_id')) AS present),
		fences AS (SELECT t.tgrelid,t.tgtype,t.tgfoid,t.tgenabled FROM pg_trigger t
			JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace
			WHERE n.nspname='mantis' AND t.tgname='mantis_staged_write_fence' AND NOT t.tgisinternal)
		SELECT
			EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('mantis.block_staged_cutover_write()')
				AND prorettype='trigger'::regtype
				AND prosrc LIKE '%RAISE EXCEPTION USING ERRCODE=''55000'', MESSAGE=''PostgreSQL target is staged for cutover'';%'),
			CASE WHEN (SELECT present FROM staged) THEN
				(SELECT count(*) FROM protected)=(SELECT count(*) FROM fences)
				AND NOT EXISTS (SELECT 1 FROM fences f WHERE f.tgtype<>62 OR f.tgenabled NOT IN ('A','O')
					OR f.tgfoid IS DISTINCT FROM to_regprocedure('mantis.block_staged_cutover_write()')::oid
					OR NOT EXISTS (SELECT 1 FROM protected p WHERE p.oid=f.tgrelid))
			ELSE NOT EXISTS (SELECT 1 FROM fences) END`).Scan(&function, &fences)
	if err != nil {
		return err
	}
	if !function || !fences {
		return errors.New("PostgreSQL staged cutover write fences do not match the migration catalog")
	}
	return nil
}

func checkCutoverHistory(ctx context.Context, db catalog) error {
	if err := checkCutoverTarget(ctx, db); err != nil {
		return err
	}
	var keys, refs, timeline bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=2 FROM pg_constraint WHERE contype='p' AND convalidated AND (
			(conrelid='mantis.imported_task_notes'::regclass AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, note_id)')
			OR (conrelid='mantis.cutover_review_receipts'::regclass AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, principal_id, request_id)'))),
		(SELECT count(*)=2 FROM pg_constraint WHERE contype='f' AND convalidated AND confrelid='mantis.tasks'::regclass AND (
			(conrelid='mantis.imported_task_notes'::regclass AND conname='imported_task_notes_task_fk')
			OR (conrelid='mantis.cutover_review_receipts'::regclass AND conname='cutover_review_receipts_task_fk'))
			AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, task_id) REFERENCES %tasks(tenant_id, project_id, id)'),
		COALESCE(pg_get_viewdef(to_regclass('mantis.task_note_timeline'),true) LIKE '%mantis.task_notes%UNION ALL%mantis.imported_task_notes%',false)`).Scan(&keys, &refs, &timeline)
	if err != nil {
		return err
	}
	if !keys || !refs || !timeline {
		return errors.New("PostgreSQL cutover task history or its task references differ from the migration catalog")
	}
	return nil
}

func checkCutoverRunner(ctx context.Context, db catalog) error {
	var authority, identity bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.runner_dispatches'::regclass
			AND contype='c' AND convalidated AND conname='runner_dispatch_authority'
			AND pg_get_constraintdef(oid) LIKE '%sqlite_cutover%release_pending%lease_generation = 0%NOT sqlite_cutover%dispatch_key IS NOT NULL%lease_generation > 0%'),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.runner_dispatches'::regclass
			AND contype='u' AND convalidated AND pg_get_constraintdef(oid)='UNIQUE (dispatch_key)')`).Scan(&authority, &identity)
	if err != nil {
		return err
	}
	if !authority || !identity {
		return errors.New("PostgreSQL imported Runner authority or dispatch key uniqueness differs from the migration catalog")
	}
	return nil
}

func checkCutoverTaskReceipts(ctx context.Context, db catalog) error {
	if err := checkCutoverTarget(ctx, db); err != nil {
		return err
	}
	var key, project bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_task_receipts'::regclass
			AND contype='p' AND convalidated
			AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, principal_id, kind, request_id)'),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_task_receipts'::regclass
			AND contype='f' AND convalidated AND confrelid='mantis.projects'::regclass
			AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)')`).Scan(&key, &project)
	if err != nil {
		return err
	}
	if !key || !project {
		return errors.New("PostgreSQL cutover task receipt key or project reference differs from the migration catalog")
	}
	return nil
}

func checkCutoverTaskReceiptKinds(ctx context.Context, db catalog, version int) error {
	kinds := []string{"create-tasks", "edit-task", "reorder-task", "dependency_added", "dependency_removed", "release-task"}
	label := "task"
	if version >= cutoverNoteReceiptsVersion {
		kinds, label = append(kinds, "add-task-note"), "note"
	}
	if version >= cutoverCheckpointReceiptsVersion {
		kinds, label = append(kinds, "save-checkpoint"), "checkpoint"
	}
	if version >= cutoverHeartbeatReceiptsVersion {
		kinds, label = append(kinds, "heartbeat-task"), "heartbeat"
	}
	var valid bool
	err := db.QueryRow(ctx, `WITH expected AS (
		SELECT 'CHECK ((kind = ANY (ARRAY[' || string_agg(quote_literal(kind) || '::text', ', ' ORDER BY position) || '])))' AS definition
		FROM unnest($1::text[]) WITH ORDINALITY AS kinds(kind, position)
	) SELECT EXISTS(
		SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_task_receipts'::regclass
			AND conname='cutover_task_receipts_kind_check' AND contype='c' AND convalidated
			AND pg_get_constraintdef(oid)=(SELECT definition FROM expected)
	)`, kinds).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("PostgreSQL cutover " + label + " receipt constraint differs from the migration catalog")
	}
	return nil
}

func checkCutoverLeaseReceipts(ctx context.Context, db catalog) error {
	if err := checkCutoverTarget(ctx, db); err != nil {
		return err
	}
	var keys, references bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=2 FROM pg_constraint WHERE contype='p' AND convalidated AND (
			(conrelid='mantis.cutover_claim_receipts'::regclass AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, principal_id, kind, request_id)')
			OR (conrelid='mantis.cutover_handoff_receipts'::regclass AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, principal_id, request_id)'))),
		(SELECT count(*)=4 FROM pg_constraint WHERE contype='f' AND convalidated AND (
			(conrelid='mantis.cutover_claim_receipts'::regclass AND (
				pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)'
				OR pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, principal_id) REFERENCES %agents(tenant_id, id)'))
			OR (conrelid='mantis.cutover_handoff_receipts'::regclass AND (
				pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, task_id) REFERENCES %tasks(tenant_id, project_id, id)'
				OR pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, principal_id) REFERENCES %agents(tenant_id, id)'))))`).Scan(&keys, &references)
	if err != nil {
		return err
	}
	if !keys || !references {
		return errors.New("PostgreSQL cutover lease receipt keys or references differ from the migration catalog")
	}
	return nil
}

func checkCutoverIdentity(ctx context.Context, db catalog) error {
	var valid bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_attrdef d
		ON (d.adrelid,d.adnum)=(a.attrelid,a.attnum)
		WHERE a.attrelid='mantis.cutover_target_stage'::regclass AND a.attname='target_id' AND NOT a.attisdropped
		AND a.atttypid='uuid'::regtype AND a.attnotnull AND pg_get_expr(d.adbin,d.adrelid)='gen_random_uuid()')`).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("PostgreSQL staged cutover target identity does not match the migration catalog")
	}
	return nil
}

func checkMongoCutoverSource(ctx context.Context, db catalog) error {
	return checkMongoCutoverCoordinates(ctx, db, false, false)
}

func checkMongoCutoverActivation(ctx context.Context, db catalog) error {
	if err := checkMongoCutoverCoordinates(ctx, db, true, false); err != nil {
		return err
	}
	_, err := readCutoverTarget(ctx, db, mongoCutoverActivationVersion)
	return err
}

func checkMongoReturnFreezeCatalog(ctx context.Context, db catalog) error {
	if err := checkMongoCutoverCoordinates(ctx, db, true, true); err != nil {
		return err
	}
	_, err := readCutoverTarget(ctx, db, mongoReturnFreezeVersion)
	return err
}

func checkMongoReturnSealCatalog(ctx context.Context, db catalog) error {
	if err := checkMongoCutoverCoordinates(ctx, db, true, true); err != nil {
		return err
	}
	var valid bool
	err := db.QueryRow(ctx, `SELECT (SELECT count(*)=2 FROM pg_constraint
		WHERE conrelid='mantis.cutover_target_stage'::regclass AND contype='c' AND convalidated
		AND ((conname='cutover_return_seal_complete' AND pg_get_constraintdef(oid)
			LIKE '%target_id%^(sqlite|mongodb)-[0-9a-f]{32}$%')
		OR (conname='cutover_mongo_source_coordinates' AND pg_get_constraintdef(oid)
			LIKE '%return_seal IS NULL%target_id%^sqlite-%return_seal IS NULL%target_id%^mongodb-%target_id%<>%mongodb-%mongo_source_id%')))`).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("PostgreSQL MongoDB return seal does not match the migration catalog")
	}
	_, err = readCutoverTarget(ctx, db, mongoReturnSealVersion)
	return err
}

func checkMongoCutoverCoordinates(ctx context.Context, db catalog, activation, mongoReturn bool) error {
	var columns, constraint bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=3 FROM pg_attribute WHERE attrelid='mantis.cutover_target_stage'::regclass AND NOT attisdropped AND (
			(attname IN ('mongo_source_id','mongo_tenant_sha256') AND atttypid='text'::regtype)
			OR (attname='mongo_catalog_version' AND atttypid='integer'::regtype))),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_target_stage'::regclass
			AND conname='cutover_mongo_source_coordinates' AND contype='c' AND convalidated
			AND pg_get_constraintdef(oid) LIKE '%num_nonnulls(mongo_source_id, mongo_tenant_sha256, mongo_catalog_version) = 0%'
			AND pg_get_constraintdef(oid) LIKE '%num_nonnulls(mongo_source_id, mongo_tenant_sha256, mongo_catalog_version) = 3%'
			AND pg_get_constraintdef(oid) LIKE '%mongo_source_id ~ ''^[0-9a-f]{32}$''%'
			AND pg_get_constraintdef(oid) LIKE '%mongo_tenant_sha256 ~ ''^[0-9a-f]{64}$''%'
			AND pg_get_constraintdef(oid) LIKE '%mongo_catalog_version >= 27%source_epoch > 1%scylla_root IS NULL%scylla_revision IS NULL%scylla_catalog_version IS NULL%activated_at IS NULL%'
			AND (NOT $1 OR (pg_get_constraintdef(oid) LIKE '%mongo_seal IS NULL%scylla_seal IS NULL%return_epoch IS NULL%activated_at IS NULL%mongo_seal IS NULL%activated_at IS NOT NULL%mongo_seal IS NOT NULL%jsonb_typeof(mongo_seal)%'
				AND EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=conrelid AND attname='mongo_seal' AND atttypid='jsonb'::regtype AND NOT attisdropped)))
			AND (NOT $2 OR pg_get_constraintdef(oid) LIKE '%scylla_seal IS NULL%return_seal IS NULL%return_epoch IS NULL%return_epoch > %mongo_seal ->> ''sealed_epoch''::text%bigint%false%'))`, activation, mongoReturn).Scan(&columns, &constraint)
	if err != nil {
		return err
	}
	if !columns || !constraint {
		return errors.New("PostgreSQL MongoDB cutover source coordinates differ from the migration catalog")
	}
	return nil
}

func checkCutoverActivation(ctx context.Context, db catalog) error {
	var columns, constraint, origin bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=5 FROM pg_attribute WHERE attrelid='mantis.cutover_target_stage'::regclass AND NOT attisdropped AND (
			(attname='target_database_oid' AND atttypid='oid'::regtype AND attnotnull)
			OR (attname='activated_target_id' AND atttypid='uuid'::regtype)
			OR (attname IN ('source_sealed_at','activated_at') AND atttypid='timestamptz'::regtype)
			OR (attname='activated_by' AND atttypid='text'::regtype))),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_target_stage'::regclass
			AND conname='cutover_activation_complete' AND contype='c' AND convalidated
			AND pg_get_constraintdef(oid) LIKE '%activated_target_id IS NOT NULL%source_sealed_at IS NOT NULL%deferred = ''{}''::jsonb%'),
		NOT EXISTS(SELECT 1 FROM mantis.cutover_target_stage WHERE target_database_oid IS DISTINCT FROM
			(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database()))`).Scan(&columns, &constraint, &origin)
	if err != nil {
		return err
	}
	if !columns || !constraint {
		return errors.New("PostgreSQL cutover activation receipt does not match the migration catalog")
	}
	if !origin {
		return errors.New("PostgreSQL cutover target belongs to a different database; restore it with Mantis")
	}
	return checkCutoverTarget(ctx, db)
}

func checkCutoverReturn(ctx context.Context, db catalog) error {
	var columns, constraint, guard bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=6 FROM pg_attribute WHERE attrelid='mantis.cutover_target_stage'::regclass AND NOT attisdropped AND (
			(attname='return_source_id' AND atttypid='uuid'::regtype)
			OR (attname='return_epoch' AND atttypid='bigint'::regtype)
			OR (attname='return_changed_at' AND atttypid='timestamptz'::regtype)
			OR (attname IN ('return_id','return_phase','return_actor') AND atttypid='text'::regtype))),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_target_stage'::regclass
			AND conname='cutover_return_complete' AND contype='c' AND convalidated
			AND pg_get_constraintdef(oid) LIKE '%return_source_id = activated_target_id%return_epoch > source_epoch%'),
		EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('mantis.block_staged_cutover_write()')
			AND prosrc LIKE '%return_phase=''frozen''%MESSAGE=''PostgreSQL source is frozen for return cutover'';%')`).Scan(&columns, &constraint, &guard)
	if err != nil {
		return err
	}
	if !columns || !constraint || !guard {
		return errors.New("PostgreSQL return cutover metadata or write fence does not match the migration catalog")
	}
	return checkCutoverTarget(ctx, db)
}

func checkCutoverReturnSeal(ctx context.Context, db catalog) error {
	var valid bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='mantis.cutover_target_stage'::regclass
			AND attname='return_seal' AND atttypid='jsonb'::regtype AND NOT attisdropped)
		AND EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_target_stage'::regclass
			AND conname='cutover_return_seal_complete' AND contype='c' AND convalidated
			AND pg_get_constraintdef(oid) LIKE '%return_phase%frozen%target_sha256%witness_sha256%')`).Scan(&valid)
	if err == nil && !valid {
		return errors.New("PostgreSQL return seal does not match the migration catalog")
	}
	return err
}

// checkCutoverScyllaSource checks the source discriminator and its guarded coordinates.
func checkCutoverScyllaSource(ctx context.Context, db catalog) error {
	var columns, constraint bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=3 FROM pg_attribute WHERE attrelid='mantis.cutover_target_stage'::regclass
			AND NOT attisdropped AND NOT attnotnull AND (
			(attname='scylla_root' AND atttypid='text'::regtype) OR
			(attname='scylla_revision' AND atttypid='bigint'::regtype) OR
			(attname='scylla_catalog_version' AND atttypid='integer'::regtype))),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.cutover_target_stage'::regclass
			AND conname='cutover_source_coordinates' AND contype='c' AND convalidated
			AND pg_get_constraintdef(oid) LIKE '%scylla_root IS NULL%scylla_revision IS NULL%scylla_catalog_version IS NULL%source_epoch > 1%'
			AND pg_get_constraintdef(oid) LIKE '%scylla_root IS NOT NULL%scylla_revision > 0%scylla_catalog_version > 0%source_epoch > 0%')`).Scan(&columns, &constraint)
	if err != nil {
		return err
	}
	if !columns || !constraint {
		return errors.New("PostgreSQL ScyllaDB cutover coordinates differ from the migration catalog")
	}
	return nil
}
