CREATE TABLE mantis.rules (
    tenant_id TEXT NOT NULL REFERENCES mantis.tenants(id),
    slug TEXT NOT NULL,
    version BIGINT NOT NULL CHECK (version > 0),
    body BYTEA NOT NULL,
    author TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id,slug,version)
);

CREATE TABLE mantis.rule_bindings (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    slug TEXT NOT NULL,
    version BIGINT,
    position BIGINT NOT NULL,
    PRIMARY KEY (tenant_id,project_id,slug),
    CONSTRAINT legacy_rule_binding_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
    CONSTRAINT legacy_rule_binding_revision_fk FOREIGN KEY (tenant_id,slug,version) REFERENCES mantis.rules(tenant_id,slug,version)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage) THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.rules FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.rule_bindings FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END;
$$;
