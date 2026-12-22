-- SPDX-License-Identifier: GPL-3.0-only
-- Run as the schema owner after applying deploy/postgres/roles.sql twice.
-- This assertion accepts both the v060 fixture and the v061 fixture.
\set ON_ERROR_STOP on

SELECT 1 / ((current_user <> :'runtime_role' AND current_user <> :'backup_role'
    AND :'runtime_role' <> :'backup_role'
    AND has_schema_privilege(:'runtime_role','mantis','USAGE')
    AND NOT has_schema_privilege(:'runtime_role','mantis','CREATE')
    AND has_table_privilege(:'runtime_role','mantis.tasks','SELECT')
    AND NOT has_table_privilege(:'runtime_role','mantis.schema_migrations','INSERT'))::integer);

SELECT to_regclass('mantis.task_links') IS NOT NULL AS has_task_links \gset
\if :has_task_links
SELECT 1 / ((current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid='mantis.task_links'::regclass)
    AND has_table_privilege(:'runtime_role','mantis.task_links','SELECT')
    AND has_table_privilege(:'runtime_role','mantis.task_links','INSERT')
    AND has_column_privilege(:'runtime_role','mantis.task_links','revision','UPDATE')
    AND has_column_privilege(:'runtime_role','mantis.task_links','deleted_at','UPDATE')
    AND has_column_privilege(:'runtime_role','mantis.task_links','deleted_by','UPDATE')
    AND NOT EXISTS (SELECT 1 FROM pg_attribute
        WHERE attrelid='mantis.task_links'::regclass AND attnum>0 AND NOT attisdropped
        AND attname NOT IN ('revision','deleted_at','deleted_by')
        AND has_column_privilege(:'runtime_role',attrelid,attnum,'UPDATE'))
    AND NOT has_table_privilege(:'runtime_role','mantis.task_links','UPDATE')
    AND NOT has_table_privilege(:'runtime_role','mantis.task_links','DELETE')
    AND NOT has_table_privilege(:'runtime_role','mantis.task_links','TRUNCATE')
    AND has_table_privilege(:'backup_role','mantis.task_links','SELECT')
    AND NOT has_table_privilege(:'backup_role','mantis.task_links','INSERT')
    AND NOT has_any_column_privilege(:'backup_role','mantis.task_links','UPDATE')
    AND NOT has_table_privilege(:'backup_role','mantis.task_links','DELETE'))::integer);
\else
\echo PG061 task_links is absent. Baseline role checks passed.
\endif
