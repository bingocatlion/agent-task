CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_business_report_runs (
    scope text,
    entry_kind int,
    command_id text,
    entry_count bigint,
    PRIMARY KEY (scope, entry_kind, command_id)
) WITH comment = 'mantis-execution:business-report-runs:v1';
