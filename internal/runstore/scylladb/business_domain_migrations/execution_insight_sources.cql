CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_insight_sources (
    source_id text,
    entry_kind int,
    entry_id text,
    project_id text,
    token_hash text,
    payload blob,
    expires_ns bigint,
    revoked_ns bigint,
    published boolean,
    operation_id uuid,
    PRIMARY KEY (source_id, entry_kind, entry_id)
) WITH comment = 'mantis-execution:insight-sources:v1';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_insight_source_hashes (
    token_hash text PRIMARY KEY,
    source_id text
) WITH comment = 'mantis-execution:insight-source-hashes:v1';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_insight_sources_by_project (
    project_id text,
    source_id text,
    PRIMARY KEY (project_id, source_id)
) WITH comment = 'mantis-execution:insight-sources-by-project:v1';
