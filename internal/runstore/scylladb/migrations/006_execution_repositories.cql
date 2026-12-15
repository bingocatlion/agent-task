CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_repository_directory (
    repository_id text,
    record_id text,
    project_id text,
    scope_id uuid,
    row_version bigint,
    operation_id uuid,
    move_id text,
    phase text,
    payload blob,
    PRIMARY KEY ((repository_id), record_id)
) WITH CLUSTERING ORDER BY (record_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:repository-directory:v6';

ALTER TABLE @keyspace@.mantis_execution_projects ADD repositories blob;
ALTER TABLE @keyspace@.mantis_execution_projects ADD repository_transfer text;
