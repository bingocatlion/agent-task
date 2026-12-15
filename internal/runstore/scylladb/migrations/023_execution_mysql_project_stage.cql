CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_stage_claim (
    scope text PRIMARY KEY,
    intent blob
) WITH comment = 'mantis-execution:mysql-stage-claim:v23';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_stage_rows (
    batch_id uuid,
    kind text,
    position bigint,
    source_id text,
    data blob,
    digest text,
    PRIMARY KEY ((batch_id, kind), position)
) WITH comment = 'mantis-execution:mysql-stage-rows:v23';

ALTER TABLE @keyspace@.mantis_execution_mysql_run_publications ADD receipt blob;
