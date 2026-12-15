CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_project_resource_ids (
    resource_id text PRIMARY KEY,
    project_id text
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:project-resource-ids:v5';

ALTER TABLE @keyspace@.mantis_execution_projects ADD join_requests blob;
ALTER TABLE @keyspace@.mantis_execution_projects ADD credential_metadata blob;
ALTER TABLE @keyspace@.mantis_execution_projects ADD credential_values blob;
