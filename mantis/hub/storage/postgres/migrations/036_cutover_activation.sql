ALTER TABLE mantis.cutover_target_stage
    ADD COLUMN target_database_oid OID,
    ADD COLUMN activated_target_id UUID,
    ADD COLUMN source_sealed_at TIMESTAMPTZ,
    ADD COLUMN activated_at TIMESTAMPTZ,
    ADD COLUMN activated_by TEXT;

UPDATE mantis.cutover_target_stage
SET target_database_oid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database());

ALTER TABLE mantis.cutover_target_stage
    ALTER COLUMN target_database_oid SET NOT NULL,
    ADD CONSTRAINT cutover_activation_complete CHECK (
        (activated_at IS NULL AND activated_by IS NULL AND activated_target_id IS NULL AND source_sealed_at IS NULL)
        OR (activated_at IS NOT NULL AND activated_by IS NOT NULL AND activated_by<>''
            AND activated_target_id IS NOT NULL AND source_sealed_at IS NOT NULL AND deferred='{}'::jsonb)
    );
