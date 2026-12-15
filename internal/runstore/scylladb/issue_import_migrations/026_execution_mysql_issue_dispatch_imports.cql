CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_issue_dispatch_imports (
    issue_id text,
    kind int,
    entry_id text,
    project_id text,
    payload blob,
    PRIMARY KEY (issue_id, kind, entry_id)
) WITH comment = 'mantis-execution:mysql-issue-dispatch-imports:v26';
