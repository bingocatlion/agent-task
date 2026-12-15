-- SPDX-License-Identifier: GPL-3.0-only
SET LOCAL search_path TO mantis_execution;

CREATE TABLE notification_bots (
  id text PRIMARY KEY, project_id text, payload jsonb, channel text NOT NULL DEFAULT '', external_app_id text NOT NULL DEFAULT '',
  tenant_key text NOT NULL DEFAULT '', receive_slot text, enabled boolean NOT NULL DEFAULT false,
  interaction_enabled boolean NOT NULL DEFAULT false, config_version bigint NOT NULL DEFAULT 0,
  credential_version bigint NOT NULL DEFAULT 0
);
CREATE INDEX idx_notification_bots_project_id ON notification_bots (project_id);
CREATE UNIQUE INDEX uq_notification_bots_receive_slot ON notification_bots (receive_slot);
CREATE TABLE notification_bot_target_receipts (
  id text PRIMARY KEY, bot_id text NOT NULL, fingerprint text NOT NULL, response jsonb NOT NULL
);
CREATE INDEX idx_notification_bot_target_receipts_bot_id ON notification_bot_target_receipts (bot_id);
CREATE TABLE notification_deliveries (
  id text PRIMARY KEY, trial_fingerprint text, trial_receipt text, report_request text, report_state text,
  report_model text, report_error text, waiting_policy text DEFAULT 'actionable', source_type text DEFAULT 'run',
  source_id text, source_name text, content_source text, project_id text, bot_id text, run_id text, node_id text,
  event_type text, target_id text, target_type text, target_name text, content text, status text, attempts bigint,
  attempt bigint, rework_count bigint, next_attempt_at timestamptz, lease_until timestamptz, lease_token text, last_error text,
  created_at timestamptz, sent_at timestamptz, send_key text, delivery_generation bigint NOT NULL DEFAULT 0,
  send_started_at_us bigint NOT NULL DEFAULT 0, platform_message_id text, confirmed_by bigint, confirmed_at timestamptz,
  receipt_source text, origin text, origin_user_id bigint NOT NULL DEFAULT 0
);
CREATE INDEX idx_notification_deliveries_bot_id ON notification_deliveries (bot_id);
CREATE INDEX idx_notification_deliveries_project_id ON notification_deliveries (project_id);
CREATE INDEX idx_notification_due ON notification_deliveries (status, next_attempt_at);
CREATE INDEX idx_notification_source ON notification_deliveries (source_type, source_id);
CREATE TABLE notification_retry_receipts (
  id text PRIMARY KEY, delivery_id text NOT NULL, actor_id bigint NOT NULL, action text NOT NULL DEFAULT 'retry',
  expected_generation bigint NOT NULL, created_at timestamptz NOT NULL
);
CREATE INDEX idx_notification_retry_receipts_delivery_id ON notification_retry_receipts (delivery_id);

CREATE TABLE bot_user_bindings (
  id text PRIMARY KEY, bot_id text, config_id text, channel text, guide_window_start timestamptz, guide_count bigint NOT NULL DEFAULT 0,
  last_link_at timestamptz, sender_id text, sender_name text, target_verified_at timestamptz, user_id bigint,
  created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_bot_user_bindings_bot_id ON bot_user_bindings (bot_id);
CREATE INDEX idx_bot_user_bindings_config_id ON bot_user_bindings (config_id);
CREATE INDEX idx_bot_user_bindings_user_id ON bot_user_bindings (user_id);
CREATE TABLE user_bot_credentials (bot_id text PRIMARY KEY, ciphertext text NOT NULL);
CREATE TABLE bot_binding_challenges (
  id text PRIMARY KEY, binding_id text, config_id text, channel text, sender_mask text, user_id bigint,
  code_hash text, status text, attempts bigint, expires_at timestamptz, created_at timestamptz
);
CREATE INDEX idx_bot_binding_challenges_binding_id ON bot_binding_challenges (binding_id);
CREATE INDEX idx_bot_binding_challenges_config_id ON bot_binding_challenges (config_id);
CREATE INDEX idx_bot_binding_challenges_expires_at ON bot_binding_challenges (expires_at);
CREATE TABLE bot_chat_origins (
  id text PRIMARY KEY, config_id text, project_id text, conversation_id text, chat_type text, chat_id text, sender_id text,
  user_id bigint NOT NULL DEFAULT 0, issue_id text, run_id text, created_at timestamptz
);
CREATE INDEX idx_bot_chat_origin_conv ON bot_chat_origins (conversation_id, created_at);
CREATE INDEX idx_bot_chat_origins_config_id ON bot_chat_origins (config_id);
CREATE INDEX idx_bot_chat_origins_issue_id ON bot_chat_origins (issue_id);
CREATE INDEX idx_bot_chat_origins_run_id ON bot_chat_origins (run_id);
CREATE TABLE bot_clarify_sessions (
  id text PRIMARY KEY, config_id text, project_id text, conversation_id text, issue_id text, chat_type text, chat_id text,
  starter_sender text, starter_user_id bigint, status text, round bigint, payload text, last_answer_at timestamptz,
  last_activity_at timestamptz, version bigint, created_at timestamptz, updated_at timestamptz
);
CREATE INDEX idx_bot_clarify_sessions_config_id ON bot_clarify_sessions (config_id);
CREATE INDEX idx_bot_clarify_sessions_conversation_id ON bot_clarify_sessions (conversation_id);
CREATE INDEX idx_bot_clarify_sessions_issue_id ON bot_clarify_sessions (issue_id);
CREATE INDEX idx_bot_clarify_sessions_status ON bot_clarify_sessions (status);
CREATE TABLE bot_connections (
  bot_id text PRIMARY KEY, owner text, lease_until timestamptz, lease_until_us bigint NOT NULL DEFAULT 0,
  epoch bigint NOT NULL DEFAULT 0, owner_changes bigint NOT NULL DEFAULT 0, last_event_at timestamptz,
  auth_failures bigint NOT NULL DEFAULT 0, ignored_group_messages bigint NOT NULL DEFAULT 0, state text,
  last_error text, updated_at timestamptz
);
CREATE TABLE bot_conversations (
  id text PRIMARY KEY, bot_id text, chat_id text, chat_type text, session_id text, updated_at timestamptz
);
CREATE INDEX idx_bot_conversations_bot_id ON bot_conversations (bot_id);
CREATE TABLE bot_interactions (
  id text PRIMARY KEY, bot_id text, conversation_id text, session_id text, sender_id text, sender_name text,
  request_id text, content text, quote text, action text, card_task_id text, delivery_id text,
  status text, reply text, last_error text, created_at timestamptz, updated_at timestamptz, project_id text,
  lease_owner text, lease_epoch bigint NOT NULL DEFAULT 0, config_version bigint NOT NULL DEFAULT 0,
  platform_event_id text, platform_message_id text, msg_type text, content_length bigint NOT NULL DEFAULT 0,
  reply_route text, route_expires_at_us bigint NOT NULL DEFAULT 0, send_key text, delivery_generation bigint NOT NULL DEFAULT 0,
  send_started_at_us bigint NOT NULL DEFAULT 0, send_attempts bigint NOT NULL DEFAULT 0, undelivered_retries bigint NOT NULL DEFAULT 0,
  next_send_at_us bigint NOT NULL DEFAULT 0, send_lease_until_us bigint NOT NULL DEFAULT 0, resent_by bigint NOT NULL DEFAULT 0,
  confirmed_by bigint NOT NULL DEFAULT 0, confirmed_at timestamptz, receipt_source text,
  terminal_reason text, send_route text, reply_to text, last_action_key text, body_purged_at timestamptz
);
CREATE INDEX idx_bot_interactions_conversation_id ON bot_interactions (conversation_id);
CREATE INDEX idx_bot_interactions_project_id ON bot_interactions (project_id);
CREATE INDEX idx_bot_interactions_session_id ON bot_interactions (session_id);
CREATE INDEX idx_bot_queue ON bot_interactions (bot_id, status, created_at);
CREATE INDEX idx_bot_send_due ON bot_interactions (bot_id, status, next_send_at_us);
CREATE TABLE bot_native_sessions (
  id text PRIMARY KEY, config_id text, project_id text, user_id bigint, conversation_id text, bot_session_id text,
  interaction_id text, engine text, requested_session_id text, native_session_id text, storage_scope text, log_path text,
  status text, cleanup_status text, cleanup_detail text, created_at timestamptz, finished_at timestamptz, cleaned_at timestamptz
);
CREATE INDEX idx_bot_native_sessions_bot_session_id ON bot_native_sessions (bot_session_id);
CREATE INDEX idx_bot_native_sessions_config_id ON bot_native_sessions (config_id);
CREATE INDEX idx_bot_native_sessions_created_at ON bot_native_sessions (created_at);
CREATE INDEX idx_bot_native_sessions_interaction_id ON bot_native_sessions (interaction_id);
CREATE INDEX idx_bot_native_sessions_native_session_id ON bot_native_sessions (native_session_id);
CREATE INDEX idx_bot_native_sessions_status ON bot_native_sessions (status);
CREATE INDEX idx_bot_native_sessions_user_id ON bot_native_sessions (user_id);
CREATE TABLE bot_pending_drafts (
  id text PRIMARY KEY, config_id text, identity_scope text, sender_id text, project_id text, user_id bigint,
  interaction_id text, summary text, drafts text, params_hash text, status text, exec_key text, result text, reason text,
  expires_at timestamptz, created_at timestamptz, updated_at timestamptz, executed_at timestamptz, body_purged_at timestamptz,
  sop_options text, sop_choice text, repo_choice text
);
CREATE INDEX idx_bot_draft_sender ON bot_pending_drafts (identity_scope, sender_id);
CREATE INDEX idx_bot_pending_drafts_config_id ON bot_pending_drafts (config_id);
CREATE INDEX idx_bot_pending_drafts_status ON bot_pending_drafts (status);
CREATE INDEX idx_bot_pending_drafts_user_id ON bot_pending_drafts (user_id);
