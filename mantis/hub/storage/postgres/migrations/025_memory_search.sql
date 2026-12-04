CREATE TABLE mantis.memory_search_outbox (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('project','task')),
    task_id TEXT NOT NULL,
    owner_id TEXT NOT NULL CHECK (owner_id=''),
    memory_key TEXT NOT NULL,
    version BIGINT NOT NULL,
    PRIMARY KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key),
    CONSTRAINT memory_search_outbox_revision_fk FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
        REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version) ON DELETE CASCADE
);

CREATE TABLE mantis.memory_search_projection (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('project','task')),
    task_id TEXT NOT NULL,
    owner_id TEXT NOT NULL CHECK (owner_id=''),
    memory_key TEXT NOT NULL,
    version BIGINT NOT NULL,
    key_id TEXT NOT NULL,
    key_tag BYTEA NOT NULL CHECK (octet_length(key_tag)=32),
    complete BOOLEAN NOT NULL,
    terms BYTEA[] NOT NULL CHECK (cardinality(terms)<=4096 AND (complete OR cardinality(terms)=0)),
    PRIMARY KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key),
    CONSTRAINT memory_search_projection_revision_fk FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
        REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version) ON DELETE CASCADE
);

CREATE INDEX memory_search_terms_idx ON mantis.memory_search_projection USING gin(terms) WHERE complete;

CREATE FUNCTION mantis.record_memory_search_change() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
    IF NEW.scope NOT IN ('project','task') THEN
        RETURN NEW;
    END IF;
    IF TG_TABLE_NAME='memory_entries' THEN
        INSERT INTO mantis.memory_search_outbox(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
        VALUES(NEW.tenant_id,NEW.project_id,NEW.scope,NEW.task_id,NEW.owner_id,NEW.memory_key,NEW.version)
        ON CONFLICT(tenant_id,project_id,scope,task_id,owner_id,memory_key) DO UPDATE SET version=EXCLUDED.version
        WHERE mantis.memory_search_outbox.version<EXCLUDED.version;
        DELETE FROM mantis.memory_search_projection p
        WHERE (p.tenant_id,p.project_id,p.scope,p.task_id,p.owner_id,p.memory_key)=
            (NEW.tenant_id,NEW.project_id,NEW.scope,NEW.task_id,NEW.owner_id,NEW.memory_key)
            AND p.version<NEW.version;
    ELSE
        DELETE FROM mantis.memory_search_outbox q
        WHERE (q.tenant_id,q.project_id,q.scope,q.task_id,q.owner_id,q.memory_key)=
            (NEW.tenant_id,NEW.project_id,NEW.scope,NEW.task_id,NEW.owner_id,NEW.memory_key)
            AND q.version<=NEW.through_version;
        DELETE FROM mantis.memory_search_projection p
        WHERE (p.tenant_id,p.project_id,p.scope,p.task_id,p.owner_id,p.memory_key)=
            (NEW.tenant_id,NEW.project_id,NEW.scope,NEW.task_id,NEW.owner_id,NEW.memory_key)
            AND p.version<=NEW.through_version;
    END IF;
    RETURN NEW;
END;
$body$;

CREATE TRIGGER memory_search_entry_change AFTER INSERT ON mantis.memory_entries
    FOR EACH ROW EXECUTE FUNCTION mantis.record_memory_search_change();
CREATE TRIGGER memory_search_delete_change AFTER INSERT OR UPDATE ON mantis.memory_tombstones
    FOR EACH ROW EXECUTE FUNCTION mantis.record_memory_search_change();

INSERT INTO mantis.memory_search_outbox(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
SELECT DISTINCT ON (m.tenant_id,m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key)
    m.tenant_id,m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key,m.version
FROM mantis.memory_entries m
LEFT JOIN mantis.memory_tombstones t USING (tenant_id,project_id,scope,task_id,owner_id,memory_key)
WHERE m.scope IN ('project','task') AND m.version>COALESCE(t.through_version,0)
ORDER BY m.tenant_id,m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key,m.version DESC;
