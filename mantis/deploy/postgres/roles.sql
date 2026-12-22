-- SPDX-License-Identifier: GPL-3.0-only
-- Apply after init or upgrade as the owner of the mantis schema and its objects.
\set ON_ERROR_STOP on
BEGIN;
SELECT 1 / ((current_user <> :'runtime_role' AND current_user <> :'backup_role' AND :'runtime_role' <> :'backup_role')::integer);

REVOKE ALL ON SCHEMA mantis FROM PUBLIC, :"runtime_role", :"backup_role";
GRANT USAGE ON SCHEMA mantis TO :"runtime_role", :"backup_role";
REVOKE ALL ON ALL TABLES IN SCHEMA mantis FROM PUBLIC, :"runtime_role", :"backup_role";
GRANT SELECT ON ALL TABLES IN SCHEMA mantis TO :"runtime_role", :"backup_role";

GRANT INSERT ON
    mantis.agent_enrollments, mantis.agent_presence, mantis.agent_registrations, mantis.agent_token_activity,
    mantis.agent_tokens, mantis.agents, mantis.command_receipts, mantis.memory_entries, mantis.memory_file_conflicts,
    mantis.memory_file_pins, mantis.memory_search_outbox, mantis.memory_search_projection, mantis.memory_tombstones,
    mantis.plan_content_keys, mantis.plan_documents, mantis.plan_import_conflicts, mantis.plan_previews,
    mantis.plan_sources, mantis.plan_stage_files, mantis.plan_stages, mantis.plans, mantis.project_events,
    mantis.project_grants, mantis.project_rule_overrides, mantis.project_rule_sets, mantis.projects,
    mantis.repository_bindings, mantis.repository_branch_inventories, mantis.repository_graph_builds,
    mantis.repository_graph_snapshots, mantis.repository_graph_targets, mantis.repository_ref_grants, mantis.repository_ref_policies,
    mantis.rule_bindings, mantis.rule_file_versions, mantis.rule_grants, mantis.rule_set_release_files, mantis.rule_set_releases,
    mantis.rule_sets, mantis.rule_sync_states, mantis.rules, mantis.runner_auto_policies, mantis.runner_bindings,
    mantis.runner_dispatch_outbox, mantis.runner_dispatches, mantis.runtime_owners, mantis.scylla_task_credential_provenance,
    mantis.task_checkpoint_versions,
    mantis.task_checkpoints, mantis.task_dependencies, mantis.task_dispatch_occupancy, mantis.task_lease_recoveries,
    mantis.task_notes, mantis.tasks, mantis.tenants, mantis.writeback_outbox
TO :"runtime_role";

GRANT UPDATE ON
    mantis.agent_enrollments, mantis.agent_presence, mantis.agent_registrations, mantis.agent_token_activity,
    mantis.agent_tokens, mantis.agents, mantis.memory_file_conflicts, mantis.memory_search_projection, mantis.memory_tombstones,
    mantis.plan_import_conflicts, mantis.plan_previews, mantis.plan_sources, mantis.plan_stages, mantis.plans,
    mantis.project_grants, mantis.project_rule_overrides, mantis.project_rule_sets, mantis.projects,
    mantis.repository_branch_inventories, mantis.repository_graph_builds, mantis.repository_graph_snapshots,
    mantis.repository_graph_targets, mantis.repository_ref_policies, mantis.rule_bindings, mantis.rule_grants, mantis.rule_sync_states,
    mantis.runner_auto_policies, mantis.runner_bindings, mantis.runner_dispatch_outbox, mantis.runner_dispatches,
    mantis.task_checkpoints, mantis.task_dependencies, mantis.task_lease_recoveries, mantis.tasks
TO :"runtime_role";
-- Bootstrap and rule publication lock their authority rows with FOR NO KEY UPDATE.
GRANT UPDATE (id) ON mantis.tenants TO :"runtime_role";
GRANT UPDATE (slug) ON mantis.rule_sets TO :"runtime_role";
-- The memory write trigger advances the durable search queue on key collision.
GRANT UPDATE (version) ON mantis.memory_search_outbox TO :"runtime_role";

GRANT DELETE ON
    mantis.memory_entries, mantis.memory_file_pins, mantis.memory_search_outbox, mantis.memory_search_projection,
    mantis.plan_stage_files, mantis.project_rule_sets, mantis.repository_graph_targets, mantis.repository_ref_grants,
    mantis.runner_dispatch_outbox, mantis.task_dispatch_occupancy, mantis.task_lease_recoveries, mantis.writeback_outbox
TO :"runtime_role";

-- Retention reservations are mutable, while completed command receipts are append-only.
SELECT to_regclass('mantis.knowledge_retention_batches') IS NOT NULL AS has_retention_batches \gset
\if :has_retention_batches
GRANT INSERT, DELETE ON mantis.knowledge_retention_batches TO :"runtime_role";
\endif
SELECT to_regclass('mantis.rule_catalog_receipts') IS NOT NULL AS has_rule_catalog_receipts \gset
\if :has_rule_catalog_receipts
GRANT INSERT ON mantis.rule_catalog_receipts TO :"runtime_role";
\endif
SELECT to_regclass('mantis.legacy_rule_publish_receipts') IS NOT NULL AS has_legacy_rule_receipts \gset
\if :has_legacy_rule_receipts
GRANT INSERT ON mantis.legacy_rule_publish_receipts TO :"runtime_role";
\endif
-- SQL 060 permits new provenance and question rows, session exit, and one answer.
SELECT to_regclass('mantis.session_instances') IS NOT NULL
    AND to_regclass('mantis.task_questions') IS NOT NULL AS has_task_questions \gset
\if :has_task_questions
GRANT INSERT (tenant_id, project_id, agent_id, owner_user_id, session_id, parent_agent_id,
    registered_by, source, definition_id, started_at)
ON mantis.session_instances TO :"runtime_role";
GRANT UPDATE (exited_at) ON mantis.session_instances TO :"runtime_role";
GRANT INSERT (tenant_id, project_id, id, task_id, attempt, lease_generation, author_id,
    session_id, recipient_id, body, created_at)
ON mantis.task_questions TO :"runtime_role";
GRANT UPDATE (answer, answered_at) ON mantis.task_questions TO :"runtime_role";
\endif
-- Keep the role script usable before and after the task link migration.
SELECT to_regclass('mantis.task_links') IS NOT NULL AS has_task_links \gset
\if :has_task_links
GRANT INSERT ON mantis.task_links TO :"runtime_role";
GRANT UPDATE (revision, deleted_at, deleted_by) ON mantis.task_links TO :"runtime_role";
\endif
SELECT to_regclass('mantis.task_hierarchy') IS NOT NULL AS has_task_hierarchy \gset
\if :has_task_hierarchy
GRANT INSERT ON mantis.task_hierarchy TO :"runtime_role";
\endif
SELECT to_regclass('mantis.managed_console_sessions') IS NOT NULL AS has_managed_console_sessions \gset
\if :has_managed_console_sessions
GRANT INSERT ON mantis.managed_console_sessions TO :"runtime_role";
\endif
COMMIT;
