CREATE TABLE mantis.task_hierarchy (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    child_task_id TEXT NOT NULL,
    parent_task_id TEXT NOT NULL,
    PRIMARY KEY (tenant_id,project_id,child_task_id),
    CONSTRAINT task_hierarchy_child_fk FOREIGN KEY (tenant_id,project_id,child_task_id)
        REFERENCES mantis.tasks(tenant_id,project_id,id) ON DELETE CASCADE,
    CONSTRAINT task_hierarchy_parent_fk FOREIGN KEY (tenant_id,project_id,parent_task_id)
        REFERENCES mantis.tasks(tenant_id,project_id,id) ON DELETE CASCADE,
    CONSTRAINT task_hierarchy_not_self CHECK (child_task_id <> parent_task_id)
);
CREATE INDEX task_hierarchy_parent ON mantis.task_hierarchy(tenant_id,project_id,parent_task_id,child_task_id);

CREATE FUNCTION mantis.check_task_hierarchy_insert() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $body$
BEGIN
    -- The project write also creates an MVCC row version, preventing two
    -- stale snapshots from committing separate halves of a cycle.
    UPDATE mantis.projects p SET event_cursor=p.event_cursor
    FROM (SELECT DISTINCT tenant_id,project_id FROM inserted_task_hierarchy) scope
    WHERE (p.tenant_id,p.id)=(scope.tenant_id,scope.project_id);

    IF EXISTS (
        WITH RECURSIVE ancestors(tenant_id,project_id,child,id) AS (
            SELECT tenant_id,project_id,child_task_id,parent_task_id FROM inserted_task_hierarchy
            UNION
            SELECT a.tenant_id,a.project_id,a.child,h.parent_task_id
            FROM ancestors a JOIN mantis.task_hierarchy h
                ON (h.tenant_id,h.project_id,h.child_task_id)=(a.tenant_id,a.project_id,a.id)
        )
        SELECT 1 FROM ancestors WHERE child=id
    ) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='Task hierarchy cycle.', CONSTRAINT='task_hierarchy_no_cycle';
    END IF;
    RETURN NULL;
END
$body$;

CREATE TRIGGER task_hierarchy_reject_cycle AFTER INSERT ON mantis.task_hierarchy
    REFERENCING NEW TABLE AS inserted_task_hierarchy
    FOR EACH STATEMENT EXECUTE FUNCTION mantis.check_task_hierarchy_insert();

CREATE FUNCTION mantis.reject_task_hierarchy_update() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $body$
BEGIN
    RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='Task hierarchy cannot be changed in place.', CONSTRAINT='task_hierarchy_immutable';
END
$body$;
CREATE TRIGGER task_hierarchy_immutable BEFORE UPDATE ON mantis.task_hierarchy
    FOR EACH STATEMENT EXECUTE FUNCTION mantis.reject_task_hierarchy_update();

-- Existing staged and return-frozen databases keep the same write fence.
DO $migration$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.tasks'::regclass AND tgname='mantis_staged_write_fence') THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.task_hierarchy FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END
$migration$;
