CREATE TABLE mantis.rule_sync_states (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    repository_id TEXT NOT NULL DEFAULT '',
    bound_repo TEXT GENERATED ALWAYS AS (NULLIF(repository_id,'')) STORED,
    principal_id TEXT NOT NULL,
    machine TEXT NOT NULL CHECK (octet_length(machine) BETWEEN 1 AND 128),
    workspace_id TEXT NOT NULL CHECK (workspace_id ~ '^[0-9a-f]{64}$'),
    target TEXT NOT NULL CHECK (target IN ('codex','claude','cursor')),
    claude_mode TEXT NOT NULL DEFAULT '',
    manifest_digest TEXT NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    revision BIGINT NOT NULL CHECK (revision>0),
    request_id TEXT NOT NULL,
    synced_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id,project_id,repository_id,principal_id,machine,workspace_id,target),
    CONSTRAINT rule_sync_states_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
    CONSTRAINT rule_sync_states_repo_fk FOREIGN KEY (tenant_id,project_id,bound_repo) REFERENCES mantis.repository_bindings(tenant_id,project_id,id),
    CONSTRAINT rule_sync_states_principal_fk FOREIGN KEY (tenant_id,principal_id) REFERENCES mantis.agents(tenant_id,id),
    CONSTRAINT rule_sync_states_mode CHECK (
        (target='claude' AND claude_mode IN ('inline','import')) OR (target<>'claude' AND claude_mode='')
    )
);
CREATE INDEX rule_sync_states_recent ON mantis.rule_sync_states(tenant_id,project_id,synced_at DESC);
CREATE INDEX rule_sync_states_recent_principal ON mantis.rule_sync_states(tenant_id,project_id,principal_id,synced_at DESC);
