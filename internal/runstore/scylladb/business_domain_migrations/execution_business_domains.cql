CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_business_domains (
    catalog text,
    entry_kind int,
    entry_key text,
    domain_id text,
    name text,
    payload blob,
    active boolean,
    updated_ns bigint,
    operation_id uuid,
    PRIMARY KEY (catalog, entry_kind, entry_key)
) WITH comment = 'mantis-execution:business-domains:v1';
