CREATE TABLE mantis.mongo_project_grant_epochs (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    epoch BIGINT NOT NULL CHECK (epoch > 1),
    PRIMARY KEY (tenant_id, project_id, agent_id),
    FOREIGN KEY (tenant_id, project_id, agent_id)
        REFERENCES mantis.project_grants(tenant_id, project_id, agent_id)
);

CREATE TABLE mantis.mongo_credential_grant_epochs (
    tenant_id TEXT NOT NULL,
    token_id TEXT NOT NULL,
    epoch BIGINT NOT NULL CHECK (epoch > 1),
    PRIMARY KEY (tenant_id, token_id),
    FOREIGN KEY (tenant_id, token_id) REFERENCES mantis.agent_tokens(tenant_id, token_id)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage
        WHERE activated_at IS NULL OR return_phase='frozen'
        OR (mongo_seal IS NOT NULL AND activated_target_id IS DISTINCT FROM target_id)) THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.mongo_project_grant_epochs FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.mongo_credential_grant_epochs FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END;
$$;
