CREATE TABLE mantis.rule_sets (
    tenant_id TEXT NOT NULL,
    slug TEXT NOT NULL,
    name TEXT NOT NULL CHECK (name<>''),
    is_global BOOLEAN NOT NULL,
    author TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    default_vars TEXT NOT NULL,
    PRIMARY KEY (tenant_id,slug)
);

CREATE TABLE mantis.rule_file_versions (
    tenant_id TEXT NOT NULL,
    slug TEXT NOT NULL,
    logical_path TEXT NOT NULL,
    target TEXT NOT NULL CHECK (target IN ('all','codex','claude','cursor')),
    selector TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version>0),
    payload TEXT NOT NULL,
    PRIMARY KEY (tenant_id,slug,logical_path,target,selector,version),
    CONSTRAINT rule_file_versions_set_fk FOREIGN KEY (tenant_id,slug) REFERENCES mantis.rule_sets(tenant_id,slug)
);

CREATE TABLE mantis.rule_set_releases (
    tenant_id TEXT NOT NULL,
    slug TEXT NOT NULL,
    release INTEGER NOT NULL CHECK (release>0),
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (fingerprint~'^[0-9a-f]{64}$'),
    notes BYTEA NOT NULL,
    author TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    default_vars TEXT NOT NULL,
    PRIMARY KEY (tenant_id,slug,release),
    UNIQUE (tenant_id,slug,request_id),
    CONSTRAINT rule_set_releases_set_fk FOREIGN KEY (tenant_id,slug) REFERENCES mantis.rule_sets(tenant_id,slug)
);

CREATE TABLE mantis.rule_set_release_files (
    tenant_id TEXT NOT NULL,
    slug TEXT NOT NULL,
    release INTEGER NOT NULL,
    logical_path TEXT NOT NULL,
    target TEXT NOT NULL,
    selector TEXT NOT NULL,
    version INTEGER NOT NULL,
    PRIMARY KEY (tenant_id,slug,release,logical_path,target,selector),
    CONSTRAINT rule_release_files_release_fk FOREIGN KEY (tenant_id,slug,release)
        REFERENCES mantis.rule_set_releases(tenant_id,slug,release),
    CONSTRAINT rule_release_files_revision_fk FOREIGN KEY (tenant_id,slug,logical_path,target,selector,version)
        REFERENCES mantis.rule_file_versions(tenant_id,slug,logical_path,target,selector,version)
);

CREATE TABLE mantis.project_rule_sets (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    repository_id TEXT NOT NULL DEFAULT '',
    bound_repo TEXT GENERATED ALWAYS AS (NULLIF(repository_id,'')) STORED,
    slug TEXT NOT NULL,
    pinned_release INTEGER,
    priority INTEGER NOT NULL,
    PRIMARY KEY (tenant_id,project_id,repository_id,slug),
    CONSTRAINT project_rule_sets_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
    CONSTRAINT project_rule_sets_repository_fk FOREIGN KEY (tenant_id,project_id,bound_repo) REFERENCES mantis.repository_bindings(tenant_id,project_id,id),
    CONSTRAINT project_rule_sets_set_fk FOREIGN KEY (tenant_id,slug) REFERENCES mantis.rule_sets(tenant_id,slug),
    CONSTRAINT project_rule_sets_pin_fk FOREIGN KEY (tenant_id,slug,pinned_release) REFERENCES mantis.rule_set_releases(tenant_id,slug,release)
);
CREATE INDEX project_rule_sets_follow_idx ON mantis.project_rule_sets(tenant_id,slug,project_id) WHERE pinned_release IS NULL;
