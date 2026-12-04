CREATE TABLE mantis.mongo_project_clock_floors (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, project_id),
    CONSTRAINT mongo_clock_project_fk FOREIGN KEY (tenant_id, project_id)
        REFERENCES mantis.projects(tenant_id, id),
    CONSTRAINT mongo_clock_observation_finite CHECK (isfinite(observed_at))
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage
        WHERE activated_at IS NULL OR return_phase='frozen'
        OR (mongo_seal IS NOT NULL AND activated_target_id IS DISTINCT FROM target_id)) THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.mongo_project_clock_floors FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END;
$$;
