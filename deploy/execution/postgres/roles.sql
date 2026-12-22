-- SPDX-License-Identifier: GPL-3.0-only
-- Run as the execution schema owner after initializing, upgrading or restoring.
\set ON_ERROR_STOP on
BEGIN;
SELECT 1 / ((current_user <> :'runtime_role' AND current_user <> :'backup_role' AND :'runtime_role' <> :'backup_role')::integer);

REVOKE ALL ON SCHEMA mantis_execution FROM PUBLIC, :"runtime_role", :"backup_role";
GRANT USAGE ON SCHEMA mantis_execution TO :"runtime_role", :"backup_role";
REVOKE ALL ON ALL TABLES IN SCHEMA mantis_execution FROM PUBLIC, :"runtime_role", :"backup_role";
REVOKE ALL ON ALL SEQUENCES IN SCHEMA mantis_execution FROM PUBLIC, :"runtime_role", :"backup_role";

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mantis_execution TO :"runtime_role";
REVOKE INSERT, UPDATE, DELETE ON mantis_execution.mantis_execution_schema_history FROM :"runtime_role";
SELECT to_regclass('mantis_execution.execution_migration_batches') IS NOT NULL AS has_migration_batches \gset
\if :has_migration_batches
REVOKE ALL ON mantis_execution.execution_migration_batches FROM :"runtime_role";
\endif
SELECT to_regclass('mantis_execution.execution_migration_cutover') IS NOT NULL AS has_migration_cutover \gset
\if :has_migration_cutover
REVOKE ALL ON mantis_execution.execution_migration_cutover FROM :"runtime_role";
REVOKE ALL ON FUNCTION mantis_execution.execution_migration_runtime_allowed() FROM PUBLIC, :"backup_role";
GRANT EXECUTE ON FUNCTION mantis_execution.execution_migration_runtime_allowed() TO :"runtime_role";
\endif
SELECT to_regclass('mantis_execution.execution_run_failure_acknowledgements') IS NOT NULL AS has_failure_acknowledgements \gset
\if :has_failure_acknowledgements
REVOKE INSERT, UPDATE, DELETE ON mantis_execution.execution_run_failure_episodes FROM :"runtime_role";
REVOKE UPDATE, DELETE ON mantis_execution.execution_run_failure_acknowledgements FROM :"runtime_role";
REVOKE ALL ON FUNCTION mantis_execution.execution_record_run_failure_episode(),
    mantis_execution.execution_record_failed_node_change(),
    mantis_execution.execution_lock_run_failure_episode(text) FROM PUBLIC, :"runtime_role", :"backup_role";
GRANT EXECUTE ON FUNCTION mantis_execution.execution_lock_run_failure_episode(text) TO :"runtime_role";
\endif
GRANT USAGE ON ALL SEQUENCES IN SCHEMA mantis_execution TO :"runtime_role";
GRANT SELECT ON ALL TABLES IN SCHEMA mantis_execution TO :"backup_role";
GRANT SELECT ON ALL SEQUENCES IN SCHEMA mantis_execution TO :"backup_role";

-- The optional cutover login must be dedicated to this operation. Database
-- CONNECT grants and revocation are controlled separately by the operator.
\if :{?cutover_role}
SELECT 1 / ((:'has_migration_cutover'::boolean AND current_user <> :'cutover_role'
    AND :'runtime_role' <> :'cutover_role' AND :'backup_role' <> :'cutover_role')::integer);
REVOKE ALL ON SCHEMA mantis_execution FROM :"cutover_role";
REVOKE ALL ON ALL TABLES IN SCHEMA mantis_execution FROM :"cutover_role";
REVOKE ALL ON ALL SEQUENCES IN SCHEMA mantis_execution FROM :"cutover_role";
REVOKE ALL ON FUNCTION mantis_execution.execution_migration_runtime_allowed() FROM :"cutover_role";
\if :has_failure_acknowledgements
REVOKE ALL ON FUNCTION mantis_execution.execution_record_run_failure_episode(),
    mantis_execution.execution_record_failed_node_change(),
    mantis_execution.execution_lock_run_failure_episode(text) FROM :"cutover_role";
\endif
GRANT USAGE ON SCHEMA mantis_execution TO :"cutover_role";
GRANT SELECT ON mantis_execution.mantis_execution_schema_history, mantis_execution.execution_migration_batches,
    mantis_execution.execution_migration_cutover TO :"cutover_role";
GRANT SELECT, UPDATE ON mantis_execution.definition_revisions, mantis_execution.generic_templates, mantis_execution.issues,
    mantis_execution.project_members, mantis_execution.projects, mantis_execution.run_artifact_blob_chunks,
    mantis_execution.run_artifact_blobs, mantis_execution.run_artifacts, mantis_execution.run_dispatch_keys,
    mantis_execution.run_evals, mantis_execution.run_events, mantis_execution.run_logs, mantis_execution.run_nodes,
    mantis_execution.run_previews, mantis_execution.run_telemetry, mantis_execution.run_workspace_checkpoint_chunks,
    mantis_execution.run_workspace_checkpoints, mantis_execution.runner_tasks, mantis_execution.runs,
    mantis_execution.tasks, mantis_execution.users, mantis_execution.workflows TO :"cutover_role";
SELECT to_regclass('mantis_execution.issue_dispatch_attempts') IS NOT NULL AS has_issue_dispatch_attempts \gset
\if :has_issue_dispatch_attempts
GRANT SELECT, UPDATE ON mantis_execution.issue_dispatch_attempts TO :"cutover_role";
\endif
GRANT INSERT, UPDATE (state, decided_at) ON mantis_execution.execution_migration_cutover TO :"cutover_role";
\endif
COMMIT;
