CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issue_calendar (
    schedule_id text,
    kind int,
    due_ms bigint,
    project_id text,
    revision bigint,
    operation_id uuid,
    ready_ms bigint,
    lease_until_ms bigint,
    payload blob,
    PRIMARY KEY ((schedule_id), kind, due_ms)
) WITH CLUSTERING ORDER BY (kind ASC, due_ms DESC)
    AND comment = 'mantis-execution:issue-calendar:v20';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issue_calendar_project (
    project_id text,
    schedule_id text,
    predecessor_revision bigint,
    operation_id uuid,
    staged_ms bigint,
    PRIMARY KEY ((project_id), schedule_id)
) WITH comment = 'mantis-execution:issue-calendar-project:v20';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_issue_calendar_due (
    bucket int,
    ready_ms bigint,
    schedule_id text,
    operation_id uuid,
    project_id text,
    predecessor_revision bigint,
    staged_ms bigint,
    PRIMARY KEY ((bucket), ready_ms, schedule_id, operation_id)
) WITH comment = 'mantis-execution:issue-calendar-due:v20';
