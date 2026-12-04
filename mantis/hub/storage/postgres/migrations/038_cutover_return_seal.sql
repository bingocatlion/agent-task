ALTER TABLE mantis.cutover_target_stage
    ADD COLUMN return_seal JSONB,
    ADD CONSTRAINT cutover_return_seal_complete CHECK (return_seal IS NULL OR (
        return_phase IS NOT DISTINCT FROM 'frozen'
        AND jsonb_typeof(return_seal) = 'object'
        AND return_seal ?& ARRAY['target_id','source_sha256','target_sha256','witness_sha256','sealed_at','sealed_by']
        AND COALESCE(return_seal->>'target_id' ~ '^sqlite-[0-9a-f]{32}$', false)
        AND COALESCE(return_seal->>'source_sha256' ~ '^[0-9a-f]{64}$', false)
        AND COALESCE(return_seal->>'target_sha256' ~ '^[0-9a-f]{64}$', false)
        AND COALESCE(return_seal->>'witness_sha256' ~ '^[0-9a-f]{64}$', false)
        AND COALESCE(return_seal->>'sealed_at' <> '', false)
        AND COALESCE(return_seal->>'sealed_by' <> '', false)
    ));
