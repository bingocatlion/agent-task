CREATE TABLE mantis.managed_console_sessions (
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    account_id BIGINT NOT NULL,
    session_id TEXT NOT NULL,
    sponsor_agent_id TEXT NOT NULL,
    sponsor_token_id TEXT NOT NULL,
    sponsor_grant_version BIGINT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id,agent_id),
    CONSTRAINT managed_console_instance_fk FOREIGN KEY (tenant_id,project_id,agent_id,session_id)
        REFERENCES mantis.session_instances(tenant_id,project_id,agent_id,session_id),
    CONSTRAINT managed_console_sponsor_grant_fk FOREIGN KEY (tenant_id,project_id,sponsor_agent_id)
        REFERENCES mantis.project_grants(tenant_id,project_id,agent_id),
    CONSTRAINT managed_console_sponsor_token_fk FOREIGN KEY (tenant_id,sponsor_token_id)
        REFERENCES mantis.agent_tokens(tenant_id,token_id),
    CONSTRAINT managed_console_coordinates CHECK (account_id > 0 AND agent_id <> sponsor_agent_id AND sponsor_grant_version > 0)
);
CREATE INDEX managed_console_account ON mantis.managed_console_sessions(tenant_id,project_id,account_id,agent_id COLLATE "C");

CREATE FUNCTION mantis.check_managed_console_binding() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $body$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM mantis.session_instances i
        JOIN mantis.agent_tokens t ON (t.tenant_id,t.token_id,t.agent_id)=(NEW.tenant_id,NEW.sponsor_token_id,NEW.sponsor_agent_id)
        WHERE (i.tenant_id,i.project_id,i.agent_id,i.session_id)=(NEW.tenant_id,NEW.project_id,NEW.agent_id,NEW.session_id)
            AND i.owner_user_id='portal:' || NEW.account_id::text AND i.registered_by=NEW.sponsor_agent_id
            AND i.source='console' AND i.exited_at IS NULL AND NEW.expires_at>i.started_at
    ) OR EXISTS (
        SELECT 1 FROM mantis.managed_console_sessions m
        WHERE m.tenant_id=NEW.tenant_id AND (m.agent_id=NEW.sponsor_agent_id OR m.sponsor_agent_id=NEW.agent_id)
    ) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='Managed console account or sponsor binding does not match.';
    END IF;
    RETURN NEW;
END
$body$;

CREATE TRIGGER managed_console_account_binding BEFORE INSERT ON mantis.managed_console_sessions
    FOR EACH ROW EXECUTE FUNCTION mantis.check_managed_console_binding();

DO $migration$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.tasks'::regclass AND tgname='mantis_staged_write_fence') THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.managed_console_sessions FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END
$migration$;
