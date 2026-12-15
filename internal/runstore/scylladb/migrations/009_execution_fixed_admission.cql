CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_fixed_admission (
    runner_id text,
    kind int,
    sequence bigint,
    run_id text,
    version bigint,
    next_seq bigint,
    occupied int,
    receipt blob,
    PRIMARY KEY ((runner_id), kind, sequence, run_id)
) WITH comment = 'mantis-execution:fixed-admission:v9';

ALTER TABLE @keyspace@.mantis_execution_run_commands ADD fixed_admission blob;
