ALTER TABLE mantis.cutover_target_stage
    ADD COLUMN mongo_source_id TEXT,
    ADD COLUMN mongo_tenant_sha256 TEXT,
    ADD COLUMN mongo_catalog_version INTEGER,
    ADD CONSTRAINT cutover_mongo_source_coordinates CHECK (
        num_nonnulls(mongo_source_id, mongo_tenant_sha256, mongo_catalog_version) = 0
        OR (num_nonnulls(mongo_source_id, mongo_tenant_sha256, mongo_catalog_version) = 3
            AND mongo_source_id ~ '^[0-9a-f]{32}$'
            AND mongo_tenant_sha256 ~ '^[0-9a-f]{64}$'
            AND mongo_catalog_version >= 27
            AND source_epoch > 1
            AND scylla_root IS NULL AND scylla_revision IS NULL AND scylla_catalog_version IS NULL
            AND activated_at IS NULL)
    );
