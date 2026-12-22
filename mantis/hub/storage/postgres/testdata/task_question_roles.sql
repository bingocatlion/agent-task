-- SPDX-License-Identifier: GPL-3.0-only
\set ON_ERROR_STOP on

\if :{?runtime_probe}
-- Use the runtime DSN on an unfenced, migrated test database.
SELECT 1 / ((current_user = :'runtime_role')::integer);
BEGIN;
SELECT session_id FROM mantis.session_instances WHERE false FOR SHARE;
SELECT q.attempt, q.lease_generation FROM mantis.task_questions q JOIN mantis.tasks t
    ON (t.tenant_id,t.project_id,t.id)=(q.tenant_id,q.project_id,q.task_id)
    WHERE false FOR UPDATE OF q;

-- Empty inputs check the actual insert/update statements without fixture writes.
INSERT INTO mantis.session_instances
    (tenant_id,project_id,agent_id,owner_user_id,session_id,parent_agent_id,registered_by,source,definition_id,started_at)
SELECT 'fixture','project','agent','account','session',NULL,'owner','console','definition',clock_timestamp()
WHERE false;
UPDATE mantis.session_instances SET exited_at=clock_timestamp() WHERE false;
INSERT INTO mantis.task_questions
    (tenant_id,project_id,id,task_id,attempt,lease_generation,author_id,session_id,recipient_id,body,created_at)
SELECT 'fixture','project','question','task',1,1,'agent','session','recipient','question',clock_timestamp()
WHERE false;
UPDATE mantis.task_questions SET answer='answer',answered_at=clock_timestamp() WHERE false;

DO $probe$
DECLARE
    denied_sql text;
BEGIN
    FOREACH denied_sql IN ARRAY ARRAY[
        'UPDATE mantis.session_instances SET owner_user_id=owner_user_id WHERE false',
        'INSERT INTO mantis.session_instances (exited_at) SELECT clock_timestamp() WHERE false',
        'DELETE FROM mantis.session_instances WHERE false',
        'UPDATE mantis.task_questions SET body=body WHERE false',
        'INSERT INTO mantis.task_questions (answer) SELECT ''answer'' WHERE false',
        'DELETE FROM mantis.task_questions WHERE false'
    ] LOOP
        BEGIN
            EXECUTE denied_sql;
            RAISE EXCEPTION 'runtime accepted an unauthorized operation: %', denied_sql;
        EXCEPTION WHEN insufficient_privilege THEN
            NULL;
        END;
    END LOOP;
END
$probe$;
ROLLBACK;
\else
-- Use the schema-owner DSN after applying deploy/postgres/roles.sql twice.
SELECT 1 / ((current_user <> :'runtime_role' AND current_user <> :'backup_role'
    AND :'runtime_role' <> :'backup_role'
    AND has_schema_privilege(:'runtime_role','mantis','USAGE')
    AND NOT has_schema_privilege(:'runtime_role','mantis','CREATE')
    AND NOT has_table_privilege(:'runtime_role','mantis.schema_migrations','INSERT')
    AND (to_regclass('mantis.session_instances') IS NULL) =
        (to_regclass('mantis.task_questions') IS NULL))::integer);

SELECT to_regclass('mantis.task_questions') IS NOT NULL AS has_task_questions \gset
\if :has_task_questions
WITH expected(relation, insert_columns, update_columns) AS (VALUES (
    'mantis.session_instances'::regclass,
    ARRAY['tenant_id','project_id','agent_id','owner_user_id','session_id','parent_agent_id',
        'registered_by','source','definition_id','started_at'],
    ARRAY['exited_at']
), (
    'mantis.task_questions'::regclass,
    ARRAY['tenant_id','project_id','id','task_id','attempt','lease_generation','author_id',
        'session_id','recipient_id','body','created_at'],
    ARRAY['answer','answered_at']
))
SELECT 1 / (bool_and(
    current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid=e.relation)
    AND has_table_privilege(:'runtime_role'::name,e.relation::oid,'SELECT')
    AND NOT has_table_privilege(:'runtime_role'::name,e.relation::oid,'INSERT')
    AND NOT has_table_privilege(:'runtime_role'::name,e.relation::oid,'UPDATE')
    AND NOT has_table_privilege(:'runtime_role'::name,e.relation::oid,'DELETE')
    AND NOT has_table_privilege(:'runtime_role'::name,e.relation::oid,'TRUNCATE')
    AND has_table_privilege(:'backup_role'::name,e.relation::oid,'SELECT')
    AND NOT has_any_column_privilege(:'backup_role'::name,e.relation::oid,'INSERT')
    AND NOT has_any_column_privilege(:'backup_role'::name,e.relation::oid,'UPDATE')
    AND NOT has_table_privilege(:'backup_role'::name,e.relation::oid,'DELETE')
    AND NOT has_table_privilege(:'backup_role'::name,e.relation::oid,'TRUNCATE')
    AND (
        SELECT count(*) FILTER (WHERE has_column_privilege(:'runtime_role'::name,e.relation::oid,a.attnum,'INSERT')
            AND a.attname::text=ANY(e.insert_columns)) = cardinality(e.insert_columns)
        AND count(*) FILTER (WHERE has_column_privilege(:'runtime_role'::name,e.relation::oid,a.attnum,'UPDATE')
            AND a.attname::text=ANY(e.update_columns)) = cardinality(e.update_columns)
        AND bool_and(
            has_column_privilege(:'runtime_role'::name,e.relation::oid,a.attnum,'INSERT') = (a.attname::text=ANY(e.insert_columns))
            AND has_column_privilege(:'runtime_role'::name,e.relation::oid,a.attnum,'UPDATE') = (a.attname::text=ANY(e.update_columns))
        )
        FROM pg_attribute a WHERE a.attrelid=e.relation AND a.attnum>0 AND NOT a.attisdropped
    )
)::integer) FROM expected e;
\else
\echo PG060 session instances and task questions are absent. Baseline role checks passed.
\endif
\endif
