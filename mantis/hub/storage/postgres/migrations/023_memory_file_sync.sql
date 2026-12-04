ALTER TABLE mantis.memory_entries
    DROP CONSTRAINT memory_entries_scope_check,
    DROP CONSTRAINT memory_entries_body_size_check,
    ADD CONSTRAINT memory_entries_scope_check CHECK (
        (scope IN ('project','file') AND task_id='' AND owner_id='') OR
        (scope='task' AND task_id<>'' AND owner_id='') OR
        (scope='agent' AND task_id='' AND owner_id<>'')
    ),
    ADD CONSTRAINT memory_entries_body_size_check CHECK (body_size BETWEEN 0 AND 262144 AND (body_size>0 OR scope='file'));

CREATE TABLE mantis.memory_file_conflicts (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    id TEXT NOT NULL,
    machine TEXT NOT NULL,
    logical_path TEXT NOT NULL,
    scope TEXT GENERATED ALWAYS AS ('file'::TEXT) STORED,
    task_id TEXT GENERATED ALWAYS AS (''::TEXT) STORED,
    owner_id TEXT GENERATED ALWAYS AS (''::TEXT) STORED,
    memory_key TEXT GENERATED ALWAYS AS (machine || '/' || logical_path) STORED,
    base_version BIGINT NOT NULL CHECK (base_version>=0),
    bound_base_version BIGINT GENERATED ALWAYS AS (NULLIF(base_version,0)) STORED,
    observed_version BIGINT NOT NULL CHECK (observed_version>0 AND observed_version>=base_version),
    incoming_body BYTEA NOT NULL,
    incoming_digest TEXT NOT NULL CHECK (incoming_digest ~ '^[0-9a-f]{64}$'),
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    resolution TEXT NOT NULL DEFAULT '',
    resolved_version BIGINT,
    resolved_by TEXT,
    resolved_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id,project_id,id),
    CONSTRAINT memory_file_conflicts_decision_check CHECK (
        (resolution='' AND resolved_version IS NULL AND resolved_by IS NULL AND resolved_at IS NULL) OR
        (resolution IN ('current','incoming','merged') AND resolved_version IS NOT NULL AND resolved_by IS NOT NULL AND resolved_at IS NOT NULL)
    ),
    CONSTRAINT memory_file_conflicts_base_fk FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,bound_base_version)
        REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version),
    CONSTRAINT memory_file_conflicts_observed_fk FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,observed_version)
        REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version),
    CONSTRAINT memory_file_conflicts_resolved_fk FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,resolved_version)
        REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
);

CREATE INDEX memory_file_conflicts_pending_idx ON mantis.memory_file_conflicts(tenant_id,project_id,id) WHERE resolution='';
