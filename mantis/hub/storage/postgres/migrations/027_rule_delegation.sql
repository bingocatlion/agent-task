ALTER TABLE mantis.projects
    ADD COLUMN rule_display_name BYTEA NOT NULL DEFAULT '',
    ADD COLUMN rule_variables TEXT NOT NULL DEFAULT '{}',
    ADD COLUMN rule_variables_revision INTEGER NOT NULL DEFAULT 0 CHECK (rule_variables_revision>=0);

CREATE TABLE mantis.rule_grants (
    tenant_id TEXT NOT NULL,
    token_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    resource TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    action TEXT NOT NULL,
    channel TEXT NOT NULL CHECK (channel IN ('rest','mcp')),
    enabled BOOLEAN NOT NULL,
    version BIGINT NOT NULL CHECK (version>0),
    rule_set_slug TEXT GENERATED ALWAYS AS (CASE WHEN resource='rule_set' THEN resource_id END) STORED,
    PRIMARY KEY (tenant_id,token_id,project_id,resource,resource_id,action,channel),
    CONSTRAINT rule_grants_token_fk FOREIGN KEY (tenant_id,token_id) REFERENCES mantis.agent_tokens(tenant_id,token_id) ON DELETE CASCADE,
    CONSTRAINT rule_grants_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
    CONSTRAINT rule_grants_set_fk FOREIGN KEY (tenant_id,rule_set_slug) REFERENCES mantis.rule_sets(tenant_id,slug),
    CONSTRAINT rule_grants_resource CHECK ((resource='rule_set' AND action='edit_draft')
        OR (resource='project_rules' AND resource_id=project_id AND action='edit_override'))
);

CREATE TABLE mantis.project_rule_overrides (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    repository_id TEXT NOT NULL DEFAULT '',
    bound_repo TEXT GENERATED ALWAYS AS (NULLIF(repository_id,'')) STORED,
    logical_path TEXT NOT NULL,
    target TEXT NOT NULL CHECK (target IN ('all','codex','claude','cursor')),
    version INTEGER NOT NULL CHECK (version>0),
    author TEXT NOT NULL,
    modified_at TIMESTAMPTZ NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (tenant_id,project_id,repository_id,logical_path,target),
    CONSTRAINT project_rule_overrides_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
    CONSTRAINT project_rule_overrides_repo_fk FOREIGN KEY (tenant_id,project_id,bound_repo) REFERENCES mantis.repository_bindings(tenant_id,project_id,id)
);
