CREATE TABLE mantis.task_links (
    tenant_id TEXT NOT NULL,
    id TEXT NOT NULL,
    source_project_id TEXT NOT NULL,
    source_task_id TEXT NOT NULL,
    target_project_id TEXT NOT NULL,
    target_task_id TEXT NOT NULL,
    relation TEXT NOT NULL CHECK (relation = 'related'),
    revision INTEGER NOT NULL DEFAULT 1,
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ(3) NOT NULL,
    deleted_by TEXT,
    deleted_at TIMESTAMPTZ,
    first_project TEXT GENERATED ALWAYS AS (LEAST(source_project_id COLLATE "C",target_project_id COLLATE "C")) STORED,
    second_project TEXT GENERATED ALWAYS AS (GREATEST(source_project_id COLLATE "C",target_project_id COLLATE "C")) STORED,
    first_task TEXT GENERATED ALWAYS AS (CASE WHEN source_project_id COLLATE "C" < target_project_id COLLATE "C"
        THEN source_task_id ELSE target_task_id END) STORED,
    second_task TEXT GENERATED ALWAYS AS (CASE WHEN source_project_id COLLATE "C" < target_project_id COLLATE "C"
        THEN target_task_id ELSE source_task_id END) STORED,
    PRIMARY KEY (tenant_id,id),
    CONSTRAINT task_links_source_fk FOREIGN KEY (tenant_id,source_project_id,source_task_id)
        REFERENCES mantis.tasks(tenant_id,project_id,id) ON DELETE CASCADE,
    CONSTRAINT task_links_target_fk FOREIGN KEY (tenant_id,target_project_id,target_task_id)
        REFERENCES mantis.tasks(tenant_id,project_id,id) ON DELETE CASCADE,
    CONSTRAINT task_links_creator_fk FOREIGN KEY (tenant_id,created_by) REFERENCES mantis.agents(tenant_id,id),
    CONSTRAINT task_links_deleter_fk FOREIGN KEY (tenant_id,deleted_by) REFERENCES mantis.agents(tenant_id,id),
    CONSTRAINT task_links_two_projects CHECK (source_project_id <> target_project_id),
    CONSTRAINT task_links_revision_lifecycle CHECK ((revision = 1 AND deleted_at IS NULL AND deleted_by IS NULL)
        OR (revision = 2 AND deleted_at IS NOT NULL AND deleted_by IS NOT NULL))
);

CREATE UNIQUE INDEX task_links_active_pair
    ON mantis.task_links(tenant_id,first_project,first_task,second_project,second_task,relation) WHERE deleted_at IS NULL;
CREATE INDEX task_links_source_activity
    ON mantis.task_links(tenant_id,source_project_id,created_at DESC,id COLLATE "C" DESC) WHERE deleted_at IS NULL;
CREATE INDEX task_links_target_activity
    ON mantis.task_links(tenant_id,target_project_id,created_at DESC,id COLLATE "C" DESC) WHERE deleted_at IS NULL;
CREATE INDEX task_links_source_task
    ON mantis.task_links(tenant_id,source_project_id,source_task_id,created_at DESC,id COLLATE "C" DESC) WHERE deleted_at IS NULL;
CREATE INDEX task_links_target_task
    ON mantis.task_links(tenant_id,target_project_id,target_task_id,created_at DESC,id COLLATE "C" DESC) WHERE deleted_at IS NULL;

-- Keep new cross-project rows fenced when upgrading a staged or frozen database.
DO $migration$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.tasks'::regclass AND tgname='mantis_staged_write_fence') THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.task_links FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END
$migration$;
