CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_run_aliases (
    run_id text PRIMARY KEY,
    command_id text,
    batch_id uuid,
    operation_id uuid
) WITH comment = 'mantis-execution:mysql-run-aliases:v22';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_run_publications (
    project_id text PRIMARY KEY,
    batch_id uuid,
    source_identity_sha256 text,
    source_sha256 text,
    dispatch_manifest blob
) WITH comment = 'mantis-execution:mysql-run-publications:v22';

ALTER TABLE @keyspace@.mantis_execution_run_commands ADD mysql_dispatch_origin blob;
