CREATE TABLE mantis.imported_task_notes (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    note_id BIGINT NOT NULL CHECK (note_id>0),
    task_id TEXT NOT NULL,
    author TEXT NOT NULL,
    kind TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id,project_id,note_id),
    CONSTRAINT imported_task_notes_task_fk FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)
);
CREATE INDEX imported_task_notes_task ON mantis.imported_task_notes(tenant_id,project_id,task_id,note_id);

CREATE VIEW mantis.task_note_timeline AS
    SELECT tenant_id,project_id,event_cursor AS note_id,task_id,author,kind,body,created_at FROM mantis.task_notes
    UNION ALL
    SELECT tenant_id,project_id,note_id,task_id,author,kind,body,created_at FROM mantis.imported_task_notes;

CREATE TABLE mantis.cutover_review_receipts (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (fingerprint~'^[0-9a-f]{64}$'),
    body JSONB NOT NULL CHECK (jsonb_typeof(body)='object'),
    task_id TEXT GENERATED ALWAYS AS (body->>'id') STORED NOT NULL,
    PRIMARY KEY (tenant_id,project_id,principal_id,request_id),
    CONSTRAINT cutover_review_receipts_task_fk FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage) THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.imported_task_notes FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.cutover_review_receipts FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END;
$$;
