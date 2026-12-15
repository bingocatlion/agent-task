CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_workspace_checkpoint_chunks (
    archive_id uuid,
    bucket int,
    chunk_index int,
    run_id text,
    data blob,
    sha256 text,
    PRIMARY KEY ((archive_id, bucket), chunk_index)
) WITH CLUSTERING ORDER BY (chunk_index ASC)
    AND comment = 'mantis-execution:workspace-checkpoint-chunks:v16';

ALTER TABLE @keyspace@.mantis_execution_run_commands ADD native_checkpoint blob;
ALTER TABLE @keyspace@.mantis_execution_run_commands ADD native_checkpoint_until_ms bigint;
