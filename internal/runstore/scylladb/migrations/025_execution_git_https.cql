CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_git_https_hosts (
    bucket int,
    authority text,
    platform text,
    addresses blob,
    revision uuid,
    PRIMARY KEY (bucket, authority)
) WITH comment = 'mantis-execution:git-https-hosts:v25';

CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_git_https_credentials (
    owner_user_id bigint,
    credential_id text,
    authority text,
    name text,
    username text,
    platform text,
    token_box text,
    revision uuid,
    PRIMARY KEY (owner_user_id, credential_id)
) WITH comment = 'mantis-execution:git-https-credentials:v25';
