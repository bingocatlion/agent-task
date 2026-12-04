CREATE TABLE mantis.memory_entries (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    task_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    memory_key TEXT NOT NULL,
    version BIGINT NOT NULL CHECK (version>0),
    body BYTEA NOT NULL,
    body_size INTEGER NOT NULL CHECK (body_size BETWEEN 1 AND 262144),
    author TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    bound_task_id TEXT GENERATED ALWAYS AS (NULLIF(task_id,'')) STORED,
    bound_owner_id TEXT GENERATED ALWAYS AS (NULLIF(owner_id,'')) STORED,
    PRIMARY KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,version),
    CONSTRAINT memory_entries_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
    CONSTRAINT memory_entries_task_fk FOREIGN KEY (tenant_id,project_id,bound_task_id) REFERENCES mantis.tasks(tenant_id,project_id,id),
    CONSTRAINT memory_entries_owner_fk FOREIGN KEY (tenant_id,bound_owner_id) REFERENCES mantis.agents(tenant_id,id),
    CONSTRAINT memory_entries_scope_check CHECK (
        (scope='project' AND task_id='' AND owner_id='') OR
        (scope='task' AND task_id<>'' AND owner_id='') OR
        (scope='agent' AND task_id='' AND owner_id<>'')
    )
);

CREATE TABLE mantis.memory_tombstones (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    task_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    memory_key TEXT NOT NULL,
    through_version BIGINT NOT NULL,
    deleted_by TEXT NOT NULL,
    deleted_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key),
    CONSTRAINT memory_tombstones_version_fk FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,through_version)
        REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
);
