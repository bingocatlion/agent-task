CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issues (
    issue_id text,
    kind int,
    entry_id text,
    project_id text,
    issue_number bigint,
    revision bigint,
    operation_id uuid,
    created_ns bigint,
    payload blob,
    images blob,
    PRIMARY KEY ((issue_id), kind, entry_id)
) WITH comment = 'mantis-execution:issues:v13';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issue_index (
    scope text,
    bucket int,
    issue_id text,
    PRIMARY KEY ((scope, bucket), issue_id)
) WITH comment = 'mantis-execution:issue-index:v13';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issue_image_chunks (
    snapshot_id uuid,
    image_position int,
    sequence int,
    data blob,
    digest text,
    PRIMARY KEY ((snapshot_id), image_position, sequence)
) WITH comment = 'mantis-execution:issue-image-chunks:v13';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issue_counters (
    project_id text PRIMARY KEY,
    value bigint,
    operation_id uuid
) WITH comment = 'mantis-execution:issue-counters:v13';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issue_comment_ids (
    comment_id text PRIMARY KEY,
    issue_id text
) WITH comment = 'mantis-execution:issue-comment-ids:v13';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_engine_instances (
    bucket int,
    instance_id text,
    role text,
    control_url text,
    workspace_host text,
    heartbeat_ms bigint,
    PRIMARY KEY ((bucket), instance_id)
) WITH comment = 'mantis-execution:engine-instances:v13';
