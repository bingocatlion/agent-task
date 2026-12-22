-- Keep the scope expression in sync with runAccessRow.access, including
-- strings.TrimSpace's Unicode whitespace and direct stamp precedence.
CREATE INDEX idx_execution_inbox_direct ON runs (
    trim(COALESCE(NULLIF(json_extract(CASE WHEN json_valid(execution_context) THEN execution_context END, '$.projectId'), 'null'), ''),
         char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)),
    id DESC
)
WHERE status IN ('running', 'waiting', 'failed') AND COALESCE(kind, '') <> 'workspace';

CREATE INDEX idx_execution_inbox_legacy ON runs (
    NULLIF(json_extract(CASE WHEN json_valid(execution_context) THEN execution_context END, '$.issueId'), 'null'),
    id DESC
)
WHERE status IN ('running', 'waiting', 'failed') AND COALESCE(kind, '') <> 'workspace'
  AND trim(COALESCE(NULLIF(json_extract(CASE WHEN json_valid(execution_context) THEN execution_context END, '$.projectId'), 'null'), ''),
           char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)) = '';

CREATE INDEX idx_execution_inbox_issue_scope ON issues (
    trim(COALESCE(NULLIF(project_id, ''), NULLIF(json_extract(CASE WHEN json_valid(payload) THEN payload END, '$.projectId'), 'null'), ''),
         char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)),
    id
);

-- Unknown effective scope must fail the inbox closed without blocking
-- migration and unrelated execution routes on an older corrupt file.
CREATE INDEX idx_execution_inbox_invalid_run ON runs (id)
WHERE status IN ('running', 'waiting', 'failed') AND COALESCE(kind, '') <> 'workspace'
  AND execution_context IS NOT NULL AND NOT json_valid(execution_context);

CREATE INDEX idx_execution_inbox_invalid_issue ON issues (id)
WHERE COALESCE(project_id, '') = '' AND payload IS NOT NULL AND NOT json_valid(payload);

CREATE INDEX idx_execution_inbox_approval_node ON run_nodes (run_id, node_id)
WHERE status = 'waiting_approval' AND attempt > 0;

CREATE INDEX idx_execution_inbox_failed_node ON run_nodes (run_id, node_id)
WHERE status = 'failed';

CREATE VIEW execution_inbox_direct AS
SELECT id AS run_id, trim(COALESCE(NULLIF(json_extract(CASE WHEN json_valid(execution_context) THEN execution_context END, '$.projectId'), 'null'), ''),
       char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)) AS project_id
FROM runs INDEXED BY idx_execution_inbox_direct
WHERE status IN ('running', 'waiting', 'failed') AND COALESCE(kind, '') <> 'workspace';

CREATE VIEW execution_inbox_legacy AS
SELECT id AS run_id, NULLIF(json_extract(CASE WHEN json_valid(execution_context) THEN execution_context END, '$.issueId'), 'null') AS issue_id
FROM runs INDEXED BY idx_execution_inbox_legacy
WHERE status IN ('running', 'waiting', 'failed') AND COALESCE(kind, '') <> 'workspace'
  AND trim(COALESCE(NULLIF(json_extract(CASE WHEN json_valid(execution_context) THEN execution_context END, '$.projectId'), 'null'), ''),
           char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)) = '';

CREATE VIEW execution_inbox_issue_scope AS
SELECT id AS issue_id, trim(COALESCE(NULLIF(project_id, ''), NULLIF(json_extract(CASE WHEN json_valid(payload) THEN payload END, '$.projectId'), 'null'), ''),
       char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)) AS project_id
FROM issues INDEXED BY idx_execution_inbox_issue_scope;

CREATE VIEW execution_inbox_approval_nodes AS
SELECT run_id, node_id, status, attempt, COALESCE(json_extract(payload, '$.reworkCount'), 0) AS rework_count,
       json_extract(payload, '$.status') = status
       AND json_extract(payload, '$.attempt') = attempt
       AND COALESCE(json_extract(payload, '$.reworkCount'), 0) >= 0
       AND NOT (COALESCE(json_extract(payload, '$.approval.attempt'), -1) = attempt
                AND COALESCE(json_extract(payload, '$.approval.reworkCount'), -1) = COALESCE(json_extract(payload, '$.reworkCount'), 0)) AS current_attempt
FROM run_nodes INDEXED BY idx_execution_inbox_approval_node
WHERE status = 'waiting_approval' AND attempt > 0;

CREATE VIEW execution_inbox_failed_nodes AS
SELECT run_id, node_id, status, attempt, COALESCE(json_extract(payload, '$.reworkCount'), 0) AS rework_count
FROM run_nodes INDEXED BY idx_execution_inbox_failed_node
WHERE status = 'failed';
