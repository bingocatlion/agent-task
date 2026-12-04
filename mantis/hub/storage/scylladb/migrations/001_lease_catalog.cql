CREATE TABLE IF NOT EXISTS @keyspace@.schema_migrations (
    scope text,
    version int,
    sha256 text,
    state text,
    prepared_at timestamp,
    applied_at timestamp,
    PRIMARY KEY (scope, version)
) WITH default_time_to_live = 0;

CREATE TABLE IF NOT EXISTS @keyspace@.tenant_heads (
    tenant_id text PRIMARY KEY,
    revision bigint,
    storage_epoch bigint,
    root_ref text,
    committed_at timestamp
) WITH default_time_to_live = 0;

CREATE TABLE IF NOT EXISTS @keyspace@.immutable_nodes (
    tenant_id text,
    bucket int,
    node_ref text,
    content_sha256 text,
    body blob,
    created_at timestamp,
    PRIMARY KEY ((tenant_id, bucket), node_ref)
) WITH default_time_to_live = 0;
