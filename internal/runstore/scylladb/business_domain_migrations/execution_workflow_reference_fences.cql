CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_workflow_reference_fences (
    workflow_id text,
    generation bigint,
    shard int,
    kind int,
    entry_key text,
    epoch bigint,
    closed boolean,
    operation_id uuid,
    command_kind text,
    command_key text,
    fingerprint text,
    settled boolean,
    PRIMARY KEY ((workflow_id, generation, shard), kind, entry_key)
) WITH CLUSTERING ORDER BY (kind ASC, entry_key ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:workflow-reference-fences:v1';
