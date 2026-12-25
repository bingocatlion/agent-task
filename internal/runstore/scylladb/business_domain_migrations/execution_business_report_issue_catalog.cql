CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_business_report_issues (
    scope text,
    entry_kind int,
    issue_id text,
    entry_count bigint,
    PRIMARY KEY (scope, entry_kind, issue_id)
) WITH comment = 'mantis-execution:business-report-issues:v1';
