CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_accounts (
    account_id bigint PRIMARY KEY,
    canonical_login text,
    account_kind text,
    account_state text,
    account_version bigint,
    account_nonce uuid,
    operation_id uuid,
    profile blob,
    password_hash blob
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:accounts:v2';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_account_bootstrap (
    bootstrap_key text PRIMARY KEY,
    bootstrap_state text,
    bootstrap_mode text,
    account_id bigint,
    account_nonce uuid,
    bootstrap_version bigint,
    operation_id uuid
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:account-bootstrap:v2';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_api_tokens (
    token_hash text PRIMARY KEY,
    token_id text,
    user_id bigint,
    name text,
    prefix text,
    created_ns bigint,
    expires_ns bigint,
    revoked_ns bigint,
    last_used_ns bigint,
    revocation_id uuid
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:api-tokens:v2';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_api_token_ids (
    token_id text PRIMARY KEY,
    user_id bigint,
    token_hash text
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:api-token-ids:v2';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_api_tokens_by_user (
    user_id bigint,
    token_id text,
    token_hash text,
    PRIMARY KEY ((user_id), token_id)
) WITH CLUSTERING ORDER BY (token_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:api-tokens-by-user:v2';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_projects (
    project_id text PRIMARY KEY,
    owner_user_id bigint,
    members blob,
    roster_version bigint,
    project_version bigint,
    operation_id uuid,
    archived_at timestamp,
    archived_by bigint,
    created_at timestamp,
    updated_at timestamp,
    settings blob
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:projects:v2';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_projects_by_user (
    user_id bigint,
    project_id text,
    PRIMARY KEY ((user_id), project_id)
) WITH CLUSTERING ORDER BY (project_id ASC) AND default_time_to_live = 0 AND comment = 'mantis-execution:projects-by-user:v2';
