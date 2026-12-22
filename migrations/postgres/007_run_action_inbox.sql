-- SPDX-License-Identifier: GPL-3.0-only
SET LOCAL search_path TO mantis_execution;

-- Match the JSON text and Unicode space handling in runAccessRow.access.
-- These invoker functions operate only on their arguments.
CREATE FUNCTION execution_inbox_run_project(ctx JSONB) RETURNS TEXT
LANGUAGE sql IMMUTABLE PARALLEL SAFE SET search_path = pg_catalog AS $body$
SELECT btrim(COALESCE(NULLIF(json_extract_path_text(ctx::json, 'projectId'), 'null'), ''), U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000')
$body$;

CREATE FUNCTION execution_inbox_run_issue(ctx JSONB) RETURNS TEXT
LANGUAGE sql IMMUTABLE PARALLEL SAFE SET search_path = pg_catalog AS $body$
SELECT NULLIF(json_extract_path_text(ctx::json, 'issueId'), 'null')
$body$;

CREATE FUNCTION execution_inbox_issue_project(project TEXT, issue JSONB) RETURNS TEXT
LANGUAGE sql IMMUTABLE PARALLEL SAFE SET search_path = pg_catalog AS $body$
SELECT btrim(COALESCE(NULLIF(project, ''), NULLIF(json_extract_path_text(issue::json, 'projectId'), 'null'), ''), U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000')
$body$;

CREATE FUNCTION execution_inbox_run_candidate(status TEXT, kind TEXT) RETURNS BOOLEAN
LANGUAGE sql IMMUTABLE PARALLEL SAFE SET search_path = pg_catalog AS $body$
SELECT status IN ('running', 'waiting', 'failed') AND COALESCE(kind, '') <> 'workspace'
$body$;

CREATE INDEX idx_execution_inbox_direct ON runs (
    execution_inbox_run_project(execution_context) COLLATE "C", id COLLATE "C" DESC
)
WHERE execution_inbox_run_candidate(status, kind);

CREATE INDEX idx_execution_inbox_legacy ON runs (
    execution_inbox_run_issue(execution_context) COLLATE "C", id COLLATE "C" DESC
)
WHERE execution_inbox_run_candidate(status, kind)
  AND execution_inbox_run_project(execution_context) = '';

CREATE INDEX idx_execution_inbox_issue_scope ON issues (
    execution_inbox_issue_project(project_id, payload) COLLATE "C", id COLLATE "C"
);

CREATE INDEX idx_execution_inbox_approval_node ON run_nodes (run_id COLLATE "C", node_id COLLATE "C")
WHERE status = 'waiting_approval' AND attempt > 0;

CREATE INDEX idx_execution_inbox_failed_node ON run_nodes (run_id COLLATE "C", node_id COLLATE "C")
WHERE status = 'failed';
