CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_schema_history (
    version int PRIMARY KEY,
    filename text,
    sha256 text,
    state text,
    batch_id text,
    started_at timestamp,
    applied_at timestamp
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:catalog-history:v1';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_run_commands (
    command_id text PRIMARY KEY,
    project_id text,
    dispatch_key text,
    fingerprint text,
    command_state text,
    command_version bigint,
    lease_owner text,
    lease_generation bigint,
    lease_until_ms bigint,
    run_status text,
    operation_id uuid,
    run_payload blob
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:run-commands:v1';
