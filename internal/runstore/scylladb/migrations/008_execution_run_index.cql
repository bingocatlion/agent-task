CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_run_index_buckets (
    scope text,
    shard int,
    month int,
    PRIMARY KEY ((scope, shard), month)
) WITH CLUSTERING ORDER BY (month DESC)
  AND comment = 'mantis-execution:run-index-buckets:v8';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_run_index (
    scope text,
    shard int,
    month int,
    created_at_ns bigint,
    command_id text,
    PRIMARY KEY ((scope, shard, month), created_at_ns, command_id)
) WITH CLUSTERING ORDER BY (created_at_ns DESC, command_id ASC)
  AND comment = 'mantis-execution:run-index:v8';

ALTER TABLE @keyspace@.mantis_execution_run_commands ADD run_header blob;
