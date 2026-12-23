CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_native_mr_candidates (
    bucket int,
    run_id text,
    project_id text,
    issue_id text,
    request_key text,
    PRIMARY KEY (bucket, run_id)
) WITH comment = 'mantis-execution:native-mr-candidates:v1';
