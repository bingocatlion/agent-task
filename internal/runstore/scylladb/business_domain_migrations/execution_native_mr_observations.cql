CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_native_mr_observations (
    provider_project text,
    review_iid bigint,
    revision bigint,
    operation_id uuid,
    checked_ns bigint,
    receipt blob,
    receipt_sha256 text,
    PRIMARY KEY ((provider_project, review_iid))
) WITH comment = 'mantis-execution:native-mr-observations:v1';
