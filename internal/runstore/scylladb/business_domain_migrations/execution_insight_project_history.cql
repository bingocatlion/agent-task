CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_insight_project_sources (
    scope text,
    entry_kind int,
    source_id text,
    entry_count bigint,
    PRIMARY KEY (scope, entry_kind, source_id)
) WITH comment = 'mantis-execution:insight-project-sources:v1';
