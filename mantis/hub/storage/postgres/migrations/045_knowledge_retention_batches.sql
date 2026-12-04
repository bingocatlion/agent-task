CREATE TABLE mantis.knowledge_retention_batches (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    body BYTEA NOT NULL CHECK (octet_length(body)>0),
    PRIMARY KEY (tenant_id,project_id),
    FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects (tenant_id,id)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage WHERE activated_at IS NULL OR return_phase='frozen') THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.knowledge_retention_batches FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END;
$$;
