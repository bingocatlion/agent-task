CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_sandboxes (
    sandbox_id text PRIMARY KEY,
    project_id text,
    row_version bigint,
    operation_id uuid,
    deleted boolean,
    payload blob
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:sandboxes:v7';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_sandboxes_by_bucket (
    bucket int,
    sandbox_id text,
    PRIMARY KEY ((bucket), sandbox_id)
) WITH CLUSTERING ORDER BY (sandbox_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:sandboxes-by-bucket:v7';
