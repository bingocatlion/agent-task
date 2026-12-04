CREATE TABLE mantis.scylla_task_credential_provenance (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    submission_revision BIGINT NOT NULL CHECK (submission_revision > 0),
    kind TEXT NOT NULL,
    token_id TEXT NOT NULL,
    valid_until TIMESTAMPTZ,
    PRIMARY KEY (tenant_id,project_id,task_id,submission_revision,kind),
    CONSTRAINT scylla_task_provenance_task_fk
        FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id),
    CONSTRAINT scylla_task_provenance_token_fk
        FOREIGN KEY (tenant_id,token_id) REFERENCES mantis.agent_tokens(tenant_id,token_id),
    CONSTRAINT scylla_task_provenance_kind_check CHECK (
        (kind='submission' AND valid_until IS NULL) OR (kind='rework' AND valid_until IS NOT NULL))
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage WHERE activated_at IS NULL OR return_phase='frozen') THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.scylla_task_credential_provenance FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END;
$$;

ALTER TABLE mantis.cutover_target_stage
    ADD COLUMN scylla_seal JSONB,
    ADD CONSTRAINT scylla_activation_seal_check CHECK (
        (scylla_seal IS NULL AND (scylla_root IS NULL OR activated_at IS NULL))
        OR (scylla_root IS NOT NULL AND activated_at IS NOT NULL AND
            scylla_seal IS NOT NULL AND jsonb_typeof(scylla_seal)='object')
    );
