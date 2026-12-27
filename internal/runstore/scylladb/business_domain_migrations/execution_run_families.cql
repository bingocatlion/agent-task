CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_run_families (
    root_id text,
    kind int,
    entry_id text,
    project_id text,
    runner_id text,
    version bigint,
    operation_id uuid,
    lease_owner text,
    lease_generation int,
    lease_until_ms bigint,
    payload blob,
    PRIMARY KEY ((root_id), kind, entry_id)
) WITH comment = 'mantis-execution:run-families:v1';
