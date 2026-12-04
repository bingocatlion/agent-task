CREATE TABLE mantis.cutover_task_receipts (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task')),
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (fingerprint~'^[0-9a-f]{64}$'),
    body JSONB NOT NULL CHECK (jsonb_typeof(body)='object'),
    PRIMARY KEY (tenant_id,project_id,principal_id,kind,request_id),
    CONSTRAINT cutover_task_receipts_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage) THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.cutover_task_receipts FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END;
$$;
