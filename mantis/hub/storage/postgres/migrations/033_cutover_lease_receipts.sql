CREATE TABLE mantis.cutover_claim_receipts (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('claim-task','claim-next','handoff-next')),
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (fingerprint~'^[0-9a-f]{64}$'),
    credential_fingerprint TEXT NOT NULL CHECK (credential_fingerprint~'^[0-9a-f]{64}$'),
    body BYTEA NOT NULL CHECK (octet_length(body)>=32),
    PRIMARY KEY (tenant_id,project_id,principal_id,kind,request_id),
    CONSTRAINT cutover_claim_receipts_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
    CONSTRAINT cutover_claim_receipts_agent_fk FOREIGN KEY (tenant_id,principal_id) REFERENCES mantis.agents(tenant_id,id)
);

CREATE TABLE mantis.cutover_handoff_receipts (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (fingerprint~'^[0-9a-f]{64}$'),
    body JSONB NOT NULL CHECK (jsonb_typeof(body)='object' AND NOT (body ? 'next')),
    next_state TEXT NOT NULL CHECK (next_state IN ('none','pending','sealed','empty','lost')),
    task_id TEXT GENERATED ALWAYS AS (body->'task'->>'id') STORED NOT NULL,
    PRIMARY KEY (tenant_id,principal_id,request_id),
    CONSTRAINT cutover_handoff_receipts_agent_fk FOREIGN KEY (tenant_id,principal_id) REFERENCES mantis.agents(tenant_id,id),
    CONSTRAINT cutover_handoff_receipts_task_fk FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage) THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.cutover_claim_receipts FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.cutover_handoff_receipts FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END;
$$;
