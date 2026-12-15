CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_workflows (
    workflow_id text,
    generic boolean,
    revision_key int,
    row_version bigint,
    generation bigint,
    revision int,
    project_id text,
    deleted boolean,
    operation_id uuid,
    updated_ns bigint,
    payload blob,
    PRIMARY KEY ((workflow_id), generic, revision_key)
) WITH CLUSTERING ORDER BY (generic ASC, revision_key ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:workflows:v4';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_workflows_by_bucket (
    bucket int,
    workflow_id text,
    generic boolean,
    PRIMARY KEY ((bucket), workflow_id, generic)
) WITH CLUSTERING ORDER BY (workflow_id ASC, generic ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:workflows-by-bucket:v4';
