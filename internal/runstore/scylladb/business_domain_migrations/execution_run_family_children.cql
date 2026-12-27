CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_run_family_children (
    child_id text PRIMARY KEY,
    root_id text,
    project_id text,
    parent_id text,
    node_id text,
    attempt int
) WITH comment = 'mantis-execution:run-family-children:v1';
