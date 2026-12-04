ALTER TABLE mantis.cutover_target_stage
    ADD COLUMN return_source_id UUID,
    ADD COLUMN return_id TEXT,
    ADD COLUMN return_epoch BIGINT,
    ADD COLUMN return_phase TEXT,
    ADD COLUMN return_changed_at TIMESTAMPTZ,
    ADD COLUMN return_actor TEXT,
    ADD CONSTRAINT cutover_return_complete CHECK (
        (return_source_id IS NULL AND return_id IS NULL AND return_epoch IS NULL AND return_phase IS NULL
            AND return_changed_at IS NULL AND return_actor IS NULL)
        OR (activated_at IS NOT NULL AND return_source_id IS NOT NULL AND return_source_id=activated_target_id
            AND return_id IS NOT NULL AND return_id<>'' AND return_epoch IS NOT NULL AND return_epoch>source_epoch
            AND return_phase IS NOT NULL AND return_phase IN ('frozen','aborted')
            AND return_changed_at IS NOT NULL AND return_actor IS NOT NULL AND return_actor<>'')
    );

CREATE OR REPLACE FUNCTION mantis.block_staged_cutover_write() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage WHERE return_phase='frozen') THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='PostgreSQL source is frozen for return cutover';
    END IF;
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='PostgreSQL target is staged for cutover';
END;
$$;
