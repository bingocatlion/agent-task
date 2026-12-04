ALTER TABLE mantis.cutover_target_stage
    ADD COLUMN scylla_root TEXT,
    ADD COLUMN scylla_revision BIGINT,
    ADD COLUMN scylla_catalog_version INTEGER,
    DROP CONSTRAINT cutover_target_stage_source_epoch_check,
    ADD CONSTRAINT cutover_source_coordinates CHECK (
        (scylla_root IS NULL AND scylla_revision IS NULL AND scylla_catalog_version IS NULL AND source_epoch > 1)
        OR (scylla_root IS NOT NULL AND (scylla_root = '' OR scylla_root ~ '^[0-9a-f]{64}$')
            AND scylla_revision IS NOT NULL AND scylla_revision > 0
            AND scylla_catalog_version IS NOT NULL AND scylla_catalog_version > 0 AND source_epoch > 0)
    );
