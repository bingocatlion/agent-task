CREATE TABLE IF NOT EXISTS @keyspace@.tenant_protection (
    tenant_id text PRIMARY KEY,
    revision bigint,
    body blob
) WITH default_time_to_live = 0;
