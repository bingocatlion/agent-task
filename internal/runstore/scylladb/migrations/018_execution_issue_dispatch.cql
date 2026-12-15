CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issue_dispatch_recovery (
    bucket int,
    issue_id text,
    head_revision bigint,
    request_key text,
    created_ms bigint,
    PRIMARY KEY ((bucket), issue_id, head_revision, request_key)
) WITH comment = 'mantis-execution:issue-dispatch-recovery:v18';

ALTER TABLE @keyspace@.mantis_execution_issues ADD dispatch_reservation text;
