CREATE TABLE IF NOT EXISTS @keyspace@.schema_migration_ownership (
    version int PRIMARY KEY,
    sha256 text,
    revision bigint,
    lease_until timestamp,
    attempts blob
) WITH default_time_to_live = 0;
