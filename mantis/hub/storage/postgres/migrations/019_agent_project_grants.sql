ALTER TABLE mantis.project_grants ADD COLUMN enabled BOOLEAN NOT NULL DEFAULT true;

ALTER TABLE mantis.agents ADD COLUMN home_project TEXT,
    ADD CONSTRAINT agents_home_project_fk FOREIGN KEY (tenant_id,home_project) REFERENCES mantis.projects(tenant_id,id);

UPDATE mantis.agents a SET home_project=(
    SELECT MIN(g.project_id) FROM mantis.project_grants g
    WHERE (g.tenant_id,g.agent_id)=(a.tenant_id,a.id) AND NOT g.is_owner
    HAVING count(*)=1
);

ALTER TABLE mantis.agent_tokens ADD COLUMN project_id TEXT,
    ADD CONSTRAINT agent_tokens_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id);

CREATE FUNCTION mantis.record_agent_home_project() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT NEW.is_owner AND NOT EXISTS (
        SELECT 1 FROM mantis.project_grants g
        WHERE (g.tenant_id,g.agent_id)=(NEW.tenant_id,NEW.agent_id) AND NOT g.is_owner AND g.project_id<>NEW.project_id
    ) THEN
        UPDATE mantis.agents SET home_project=NEW.project_id
        WHERE (tenant_id,id)=(NEW.tenant_id,NEW.agent_id) AND home_project IS NULL;
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER agent_home_project AFTER INSERT ON mantis.project_grants
    FOR EACH ROW EXECUTE FUNCTION mantis.record_agent_home_project();
