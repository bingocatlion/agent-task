CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_project_auto_queue (
    scope text,
    bucket int,
    queued_ns bigint,
    run_id text,
    project_id text,
    dispatch_key text,
    PRIMARY KEY ((scope, bucket), queued_ns, run_id)
) WITH comment = 'mantis-execution:project-auto-queue:v21';

ALTER TABLE @keyspace@.mantis_execution_run_commands ADD project_auto_abandoned_ns bigint;
