-- SPDX-License-Identifier: GPL-3.0-only
SET LOCAL search_path TO mantis_execution;

CREATE TABLE assistant_diagnostics (
  generation_id text PRIMARY KEY, session_id text, user_id bigint, payload jsonb, updated_at timestamptz
);
CREATE INDEX idx_assistant_diagnostics_session ON assistant_diagnostics (session_id, user_id);
CREATE TABLE assistant_generations (
  session_id text PRIMARY KEY, user_id bigint, generation_id text, status text, cancel_requested boolean,
  payload jsonb, updated_at timestamptz, finished_at timestamptz, workspace_run_id text, workspace_lease text
);
CREATE INDEX idx_assistant_generations_user_id ON assistant_generations (user_id);
CREATE TABLE assistant_preferences (
  user_id bigint PRIMARY KEY, proactive_roles boolean NOT NULL DEFAULT false, proactive_sops boolean NOT NULL DEFAULT false,
  steer_on_send boolean NOT NULL DEFAULT false, workspace_driver varchar(16) NOT NULL DEFAULT '', instructions text,
  approval_review_mode text NOT NULL DEFAULT '', approval_review_model text NOT NULL DEFAULT '',
  approval_review_api_json text, updated_at timestamptz
);
CREATE TABLE assistant_session_reads (
  user_id bigint, session_id text, generation_id text, updated_at timestamptz, PRIMARY KEY (user_id, session_id)
);
CREATE INDEX idx_assistant_session_reads_session ON assistant_session_reads (session_id);
CREATE TABLE assistant_sessions (
  id text PRIMARY KEY, user_id bigint, project_id text, title text, model text, source text, task_id text,
  payload jsonb, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_assistant_sessions_source ON assistant_sessions (source);
CREATE INDEX idx_assistant_sessions_user_updated ON assistant_sessions (updated_at, user_id);
CREATE TABLE assistant_tasks (
  id text PRIMARY KEY, user_id bigint, project_id text, name text, enabled bigint, interval_sec bigint,
  last_run_at timestamptz, payload jsonb, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_assistant_tasks_due ON assistant_tasks (last_run_at, enabled);
CREATE INDEX idx_assistant_tasks_user ON assistant_tasks (user_id);
CREATE TABLE shared_schedule_versions (
  id text PRIMARY KEY, shared_task_id text, version bigint, payload jsonb, created_at timestamptz
);
CREATE UNIQUE INDEX idx_shared_schedule_version ON shared_schedule_versions (shared_task_id, version);
CREATE TABLE schedule_jobs (id text PRIMARY KEY, name text, enabled bigint, payload jsonb, updated_at timestamptz);
CREATE TABLE schedule_job_executions (
  id text PRIMARY KEY, job_id text, project_id text, trace_id text, status text,
  payload jsonb, started_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_schedule_job_executions_job ON schedule_job_executions (job_id);
CREATE INDEX idx_schedule_job_executions_project ON schedule_job_executions (project_id);
CREATE INDEX idx_schedule_job_executions_started ON schedule_job_executions (started_at);
CREATE INDEX idx_schedule_job_executions_trace ON schedule_job_executions (trace_id);
CREATE TABLE schedule_job_execution_stats (
  job_id text, bucket_hour timestamptz, project_id text,
  finished bigint NOT NULL DEFAULT 0, success bigint NOT NULL DEFAULT 0, failed bigint NOT NULL DEFAULT 0,
  timed bigint NOT NULL DEFAULT 0, duration_ms bigint NOT NULL DEFAULT 0, metered bigint NOT NULL DEFAULT 0,
  tokens_total bigint NOT NULL DEFAULT 0, tokens_input bigint NOT NULL DEFAULT 0, tokens_output bigint NOT NULL DEFAULT 0,
  tokens_cache_read bigint NOT NULL DEFAULT 0, tokens_cache_write bigint NOT NULL DEFAULT 0, priced bigint NOT NULL DEFAULT 0,
  cost_usd double precision NOT NULL DEFAULT 0, PRIMARY KEY (job_id, bucket_hour)
);
CREATE INDEX idx_schedule_job_execution_stats_project ON schedule_job_execution_stats (project_id);

CREATE TABLE chat_rooms (
  id text PRIMARY KEY, project_id text, name text, created_by bigint, payload jsonb,
  created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_chat_rooms_project ON chat_rooms (project_id);
CREATE TABLE chat_messages (
  id text PRIMARY KEY, room_id text, user_id bigint, kind text, issue_id text, thread_id text, payload jsonb, created_at timestamptz
);
CREATE INDEX idx_chat_messages_room ON chat_messages (created_at, room_id);
CREATE INDEX idx_chat_messages_thread ON chat_messages (thread_id);
CREATE TABLE requirement_spaces (
  id text PRIMARY KEY, project_id text, issue_id text, payload jsonb, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_requirement_spaces_project ON requirement_spaces (project_id);
CREATE INDEX idx_requirement_spaces_issue ON requirement_spaces (issue_id);
CREATE TABLE space_members (space_id text, user_id bigint, payload jsonb, created_at timestamptz, PRIMARY KEY (space_id, user_id));
CREATE TABLE space_threads (id text PRIMARY KEY, space_id text, run_id text, payload jsonb, created_at timestamptz);
CREATE INDEX idx_space_threads_space ON space_threads (space_id);
CREATE TABLE space_artifacts (
  id text PRIMARY KEY, space_id text, kind text, version bigint, payload jsonb, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_space_artifacts_space ON space_artifacts (space_id);
CREATE TABLE space_artifact_revisions (
  artifact_id text, version bigint, space_id text, payload jsonb, created_at timestamptz, PRIMARY KEY (artifact_id, version)
);

CREATE TABLE run_previews (
  id text PRIMARY KEY, run_id text, project_id text, kind text, status text, source_path text, storage_key text,
  content_sha256 text, compressed_size bigint, expanded_size bigint, file_count bigint, entry_file text, spa_fallback boolean,
  backend_url text, owner_runner_id text, screenshot_key text, error_text text, upload_token_hash text, upload_max_bytes bigint,
  upload_expires_at timestamptz, archive_lease_until timestamptz, last_accessed_at timestamptz,
  expires_at timestamptz, created_at timestamptz, updated_at timestamptz
);
CREATE UNIQUE INDEX uq_run_previews_run ON run_previews (run_id);
CREATE INDEX idx_run_previews_project ON run_previews (created_at, project_id);
CREATE INDEX idx_run_previews_status_expiry ON run_previews (expires_at, status);
CREATE TABLE preview_blobs (sha256 text PRIMARY KEY, content bytea, size bigint, created_at timestamptz);
CREATE TABLE preview_sessions (
  id text PRIMARY KEY, preview_id text, token_hash text, backend_url text,
  expires_at timestamptz, created_at timestamptz, last_accessed_at timestamptz, revoked_at timestamptz
);
CREATE INDEX idx_preview_sessions_preview ON preview_sessions (preview_id);
CREATE UNIQUE INDEX uq_preview_sessions_hash ON preview_sessions (token_hash);

CREATE TABLE asset_versions (
  asset_kind text, asset_id text, version bigint, hash text, source text, proposal_id text, payload jsonb, created_at timestamptz,
  PRIMARY KEY (asset_kind, asset_id, version)
);
CREATE TABLE run_asset_pins (
  run_id text, asset_kind text, asset_id text, version bigint, hash text, created_at timestamptz,
  PRIMARY KEY (run_id, asset_kind, asset_id)
);
CREATE TABLE evo_asset_gates (asset_kind text, asset_id text, PRIMARY KEY (asset_kind, asset_id));
CREATE TABLE evo_findings (
  id text PRIMARY KEY, project_id text, status text, asset_kind text, asset_id text,
  payload jsonb, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_evo_findings_asset ON evo_findings (asset_kind, asset_id);
CREATE INDEX idx_evo_findings_project_status ON evo_findings (project_id, status);
CREATE TABLE evo_policies (
  asset_kind text, asset_id text, project_id text, level bigint, payload jsonb, updated_at timestamptz,
  PRIMARY KEY (asset_kind, asset_id)
);
CREATE INDEX idx_evo_policies_project ON evo_policies (project_id);
CREATE TABLE evo_proposals (
  id text PRIMARY KEY, revision bigint NOT NULL DEFAULT 0, project_id text, status text, asset_kind text, asset_id text,
  payload jsonb, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_evo_proposals_asset ON evo_proposals (asset_kind, asset_id);
CREATE INDEX idx_evo_proposals_project ON evo_proposals (project_id);
CREATE INDEX idx_evo_proposals_status ON evo_proposals (status);
CREATE TABLE evo_queue (
  id text PRIMARY KEY, project_id text, status text, finding_id text, asset_kind text, asset_id text,
  payload jsonb, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_evo_queue_asset ON evo_queue (asset_kind, asset_id);
CREATE UNIQUE INDEX idx_evo_queue_finding ON evo_queue (finding_id);
CREATE INDEX idx_evo_queue_project_status ON evo_queue (project_id, status);
CREATE TABLE evo_replays (
  id text PRIMARY KEY, proposal_id text, run_id text, status text, payload jsonb, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_evo_replays_proposal ON evo_replays (proposal_id);
CREATE INDEX idx_evo_replays_run ON evo_replays (run_id);
CREATE TABLE evo_samples (project_id text, run_id text, payload jsonb, created_at timestamptz, PRIMARY KEY (project_id, run_id));
CREATE TABLE evo_signals (
  id text PRIMARY KEY, project_id text, run_id text, kind text, payload jsonb, created_at timestamptz
);
CREATE INDEX idx_evo_signals_project_created ON evo_signals (project_id, created_at);
CREATE INDEX idx_evo_signals_run ON evo_signals (run_id);
CREATE TABLE evo_sop_policies (
  project_id text, workflow_id text, payload jsonb, updated_at timestamptz, PRIMARY KEY (project_id, workflow_id)
);
CREATE INDEX idx_evo_sop_policies_project ON evo_sop_policies (project_id);

CREATE TABLE insight_sources (
  id text PRIMARY KEY, project_id text, token_hash text, payload jsonb, expires_at timestamptz, revoked_at timestamptz
);
CREATE INDEX idx_insight_sources_project_id ON insight_sources (project_id);
CREATE UNIQUE INDEX idx_insight_sources_token_hash ON insight_sources (token_hash);
CREATE TABLE insight_executions (
  id text PRIMARY KEY, execution_key text, source_id text, project_id text, user_id bigint, payload jsonb, content_hash text,
  finished_at timestamptz, received_at timestamptz
);
CREATE UNIQUE INDEX idx_insight_executions_execution_key ON insight_executions (execution_key);
CREATE INDEX idx_insight_executions_source_id ON insight_executions (source_id);
CREATE INDEX idx_insight_executions_user_id ON insight_executions (user_id);
CREATE INDEX idx_insight_project_finished ON insight_executions (project_id, finished_at);

CREATE TABLE knowledge_connectors (
  id text PRIMARY KEY, owner_user_id bigint NOT NULL DEFAULT 0, name text NOT NULL, type text NOT NULL, endpoint text NOT NULL,
  config_json jsonb, secret_enc text, enabled boolean NOT NULL, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_knowledge_connectors_owner ON knowledge_connectors (owner_user_id);
CREATE TABLE knowledge_settings (id text PRIMARY KEY, payload jsonb, token text, updated_at timestamptz);
CREATE TABLE knowledge_submissions (
  id text PRIMARY KEY, project_id text, run_id text, artifact_id text, status text, payload jsonb,
  created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_knowledge_submissions_artifact ON knowledge_submissions (artifact_id);
CREATE INDEX idx_knowledge_submissions_project ON knowledge_submissions (project_id);
CREATE INDEX idx_knowledge_submissions_run ON knowledge_submissions (run_id);
CREATE INDEX idx_knowledge_submissions_status ON knowledge_submissions (status);
CREATE TABLE knowledge_connector_usage_counts (
  owner_user_id bigint NOT NULL DEFAULT 0, connector_id text, call_count bigint NOT NULL DEFAULT 0,
  search_count bigint NOT NULL DEFAULT 0, read_count bigint NOT NULL DEFAULT 0, document_hit_count bigint NOT NULL DEFAULT 0,
  error_count bigint NOT NULL DEFAULT 0, last_called_at timestamptz, created_at timestamptz, updated_at timestamptz,
  PRIMARY KEY (owner_user_id, connector_id)
);
CREATE TABLE knowledge_document_usage_counts (
  owner_user_id bigint NOT NULL DEFAULT 0, connector_id text, document_key text, source_id text NOT NULL DEFAULT '',
  source_name text NOT NULL DEFAULT '', document_id text NOT NULL DEFAULT '', title text NOT NULL DEFAULT '',
  file_name text NOT NULL DEFAULT '', call_count bigint NOT NULL DEFAULT 0, search_hit_count bigint NOT NULL DEFAULT 0,
  read_count bigint NOT NULL DEFAULT 0, cited_count bigint NOT NULL DEFAULT 0, last_called_at timestamptz,
  created_at timestamptz, updated_at timestamptz, PRIMARY KEY (owner_user_id, connector_id, document_key)
);
CREATE INDEX idx_knowledge_doc_usage_owner_calls ON knowledge_document_usage_counts (owner_user_id, call_count);
CREATE TABLE knowledge_usage_events (
  id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, owner_user_id bigint NOT NULL DEFAULT 0, read_id text NOT NULL DEFAULT '',
  connector_id text NOT NULL, document_key text NOT NULL, source_id text NOT NULL DEFAULT '', source_name text NOT NULL DEFAULT '',
  document_id text NOT NULL DEFAULT '', title text NOT NULL DEFAULT '', file_name text NOT NULL DEFAULT '',
  action text NOT NULL DEFAULT 'search_hit', tool text NOT NULL DEFAULT '', query text NOT NULL DEFAULT '', cited boolean NOT NULL DEFAULT false,
  caller_kind text NOT NULL DEFAULT '', workflow_id text NOT NULL DEFAULT '', workflow_name text NOT NULL DEFAULT '',
  run_id text NOT NULL DEFAULT '', node_id text NOT NULL DEFAULT '', node_name text NOT NULL DEFAULT '',
  agent_id text NOT NULL DEFAULT '', agent_name text NOT NULL DEFAULT '', session_id text NOT NULL DEFAULT '',
  session_title text NOT NULL DEFAULT '', space_id text NOT NULL DEFAULT '', space_title text NOT NULL DEFAULT '',
  issue_id text NOT NULL DEFAULT '', issue_title text NOT NULL DEFAULT '', project_id text NOT NULL DEFAULT '',
  called_at timestamptz NOT NULL, created_at timestamptz
);
CREATE INDEX idx_kb_usage_events_owner_caller ON knowledge_usage_events (owner_user_id, caller_kind, called_at);
CREATE INDEX idx_kb_usage_events_owner_doc ON knowledge_usage_events (owner_user_id, connector_id, document_key, called_at);
CREATE INDEX idx_kb_usage_events_owner_read ON knowledge_usage_events (owner_user_id, read_id);
CREATE INDEX idx_kb_usage_events_owner_time ON knowledge_usage_events (owner_user_id, called_at);
