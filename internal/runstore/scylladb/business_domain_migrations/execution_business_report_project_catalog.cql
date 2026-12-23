CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_business_report_projects (
    bucket int,
    entry_kind int,
    project_id text,
    entry_count bigint,
    PRIMARY KEY (bucket, entry_kind, project_id)
) WITH comment = 'mantis-execution:business-report-projects:v1';
