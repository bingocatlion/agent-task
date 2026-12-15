CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_asset_catalog (
    catalog text,
    kind int,
    asset_id text,
    variant text,
    revision bigint,
    operation_id uuid,
    payload blob,
    files blob,
    PRIMARY KEY ((catalog), kind, asset_id, variant)
) WITH comment = 'mantis-execution:asset-catalog:v14';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_asset_files (
    snapshot_id uuid,
    file_path text,
    sequence int,
    data blob,
    digest text,
    PRIMARY KEY ((snapshot_id), file_path, sequence)
) WITH comment = 'mantis-execution:asset-files:v14';
