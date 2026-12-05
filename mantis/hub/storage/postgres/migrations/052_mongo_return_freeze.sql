ALTER TABLE mantis.cutover_target_stage
    DROP CONSTRAINT cutover_mongo_source_coordinates,
    ADD CONSTRAINT cutover_mongo_source_coordinates CHECK (
        (num_nonnulls(mongo_source_id, mongo_tenant_sha256, mongo_catalog_version) = 0 AND mongo_seal IS NULL)
        OR (num_nonnulls(mongo_source_id, mongo_tenant_sha256, mongo_catalog_version) = 3
            AND mongo_source_id ~ '^[0-9a-f]{32}$'
            AND mongo_tenant_sha256 ~ '^[0-9a-f]{64}$'
            AND mongo_catalog_version >= 27 AND source_epoch > 1
            AND scylla_root IS NULL AND scylla_revision IS NULL AND scylla_catalog_version IS NULL
            AND scylla_seal IS NULL AND return_seal IS NULL
            AND (return_epoch IS NULL OR COALESCE(return_epoch > (mongo_seal->>'sealed_epoch')::bigint, false))
            AND ((activated_at IS NULL AND mongo_seal IS NULL)
                OR (activated_at IS NOT NULL AND mongo_catalog_version >= 28
                    AND mongo_seal IS NOT NULL AND jsonb_typeof(mongo_seal) = 'object')))
    );
