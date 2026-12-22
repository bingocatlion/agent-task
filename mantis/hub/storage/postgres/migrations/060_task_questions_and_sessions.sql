CREATE TABLE mantis.session_instances (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    owner_user_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    parent_agent_id TEXT,
    registered_by TEXT NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('console','platform')),
    definition_id TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    exited_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id,agent_id),
    UNIQUE (tenant_id,project_id,agent_id,session_id),
    CONSTRAINT session_instances_project_agent_fk FOREIGN KEY (tenant_id,project_id,agent_id) REFERENCES mantis.project_grants(tenant_id,project_id,agent_id),
    FOREIGN KEY (tenant_id,parent_agent_id) REFERENCES mantis.session_instances(tenant_id,agent_id),
    FOREIGN KEY (tenant_id,registered_by) REFERENCES mantis.agents(tenant_id,id)
);
CREATE UNIQUE INDEX session_instances_root ON mantis.session_instances(tenant_id,project_id,owner_user_id,session_id)
    WHERE parent_agent_id IS NULL;

CREATE TABLE mantis.task_questions (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt BIGINT NOT NULL CHECK (attempt > 0),
    lease_generation BIGINT NOT NULL CHECK (lease_generation > 0),
    author_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    recipient_id TEXT NOT NULL CHECK (recipient_id <> author_id),
    body TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    answer TEXT,
    answered_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id,project_id,id),
    CONSTRAINT task_questions_task_fk FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id) ON DELETE CASCADE,
    CONSTRAINT task_questions_session_fk FOREIGN KEY (tenant_id,project_id,author_id,session_id)
        REFERENCES mantis.session_instances(tenant_id,project_id,agent_id,session_id),
    CHECK ((answer IS NULL) = (answered_at IS NULL))
);
CREATE INDEX task_questions_task ON mantis.task_questions(tenant_id,project_id,task_id,id COLLATE "C");
CREATE INDEX task_questions_inbox ON mantis.task_questions(tenant_id,project_id,recipient_id,id COLLATE "C") WHERE answered_at IS NULL;

-- Preserve a staged or return-frozen database's existing relation fences.
DO $migration$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.tasks'::regclass AND tgname='mantis_staged_write_fence') THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.session_instances FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.task_questions FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END
$migration$;
