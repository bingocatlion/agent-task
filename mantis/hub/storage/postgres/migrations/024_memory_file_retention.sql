ALTER TABLE mantis.memory_file_conflicts
    ALTER COLUMN bound_base_version DROP EXPRESSION,
    ADD CONSTRAINT memory_file_conflicts_bound_base_check
        CHECK (bound_base_version IS NULL OR (bound_base_version=base_version AND bound_base_version>0));

CREATE INDEX memory_file_conflicts_file_idx ON mantis.memory_file_conflicts(tenant_id,project_id,memory_key);

CREATE TABLE mantis.memory_file_pins (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    memory_key TEXT NOT NULL,
    version BIGINT NOT NULL,
    scope TEXT GENERATED ALWAYS AS ('file'::TEXT) STORED,
    task_id TEXT GENERATED ALWAYS AS (''::TEXT) STORED,
    owner_id TEXT GENERATED ALWAYS AS (''::TEXT) STORED,
    PRIMARY KEY (tenant_id,project_id,memory_key,version),
    CONSTRAINT memory_file_pins_version_fk FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
        REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
);
