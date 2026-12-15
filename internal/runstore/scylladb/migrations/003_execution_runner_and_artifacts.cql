CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_runners (
    runner_id text PRIMARY KEY,
    owner_user_id bigint,
    runner_state text,
    runner_status text,
    row_version bigint,
    operation_id uuid,
    session_hash text,
    session_generation bigint,
    session_expires_ms bigint,
    last_seen_ms bigint,
    created_ms bigint,
    updated_ms bigint,
    cleanup_pending boolean,
    profile blob,
    shares blob
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:runners:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_runner_sessions (
    session_hash text PRIMARY KEY,
    runner_id text,
    session_generation bigint
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:runner-sessions:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_runners_by_scope (
    scope text,
    bucket int,
    runner_id text,
    PRIMARY KEY ((scope, bucket), runner_id)
) WITH CLUSTERING ORDER BY (runner_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:runners-by-scope:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_runner_tasks (
    task_id text,
    cursor bigint,
    runner_id text,
    run_id text,
    node_id text,
    provider text,
    task_status text,
    desired_state text,
    lease_owner text,
    attempt int,
    max_attempts int,
    lease_until_ms bigint,
    created_ms bigint,
    updated_ms bigint,
    started_ms bigint,
    completed_ms bigint,
    task_version bigint,
    operation_id uuid,
    event_cursor bigint,
    lease_expired boolean,
    input_payload blob,
    result_payload blob,
    event_payload blob,
    PRIMARY KEY ((task_id), cursor)
) WITH CLUSTERING ORDER BY (cursor ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:runner-tasks:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_runner_task_queue (
    runner_id text,
    created_ms bigint,
    task_id text,
    PRIMARY KEY ((runner_id), created_ms, task_id)
) WITH CLUSTERING ORDER BY (created_ms ASC, task_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:runner-task-queue:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_runner_task_by_run (
    run_id text,
    created_ms bigint,
    task_id text,
    PRIMARY KEY ((run_id), created_ms, task_id)
) WITH CLUSTERING ORDER BY (created_ms ASC, task_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:runner-task-by-run:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_runner_task_catalog (
    bucket int,
    created_ms bigint,
    task_id text,
    PRIMARY KEY ((bucket), created_ms, task_id)
) WITH CLUSTERING ORDER BY (created_ms ASC, task_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:runner-task-catalog:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_runner_task_active (
    bucket int,
    task_id text,
    PRIMARY KEY ((bucket), task_id)
) WITH CLUSTERING ORDER BY (task_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:runner-task-active:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_artifact_blobs (
    artifact_key text PRIMARY KEY,
    run_id text,
    blob_id text,
    upload_id uuid,
    size bigint,
    chunks int,
    digest text
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:artifact-blobs:v3';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_artifact_chunks (
    upload_id uuid,
    sequence int,
    data blob,
    digest text,
    PRIMARY KEY ((upload_id), sequence)
) WITH CLUSTERING ORDER BY (sequence ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:artifact-chunks:v3';
