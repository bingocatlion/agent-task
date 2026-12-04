ALTER TABLE mantis.task_lease_recoveries
    ADD COLUMN source_agent_id TEXT,
    ADD COLUMN source_grant_epoch BIGINT,
    ADD COLUMN source_result JSONB,
    ADD COLUMN source_revoked BOOLEAN NOT NULL DEFAULT false,
    ADD CONSTRAINT scylla_recovery_source_agent_fk
        FOREIGN KEY (tenant_id,source_agent_id) REFERENCES mantis.agents(tenant_id,id),
    ADD CONSTRAINT scylla_recovery_source_shape CHECK (
        (source_agent_id IS NULL AND source_grant_epoch IS NULL AND source_result IS NULL AND NOT source_revoked)
        OR
        (source_agent_id IS NOT NULL AND source_grant_epoch IS NOT NULL AND source_grant_epoch > 0
            AND consumed=(source_result IS NOT NULL)
            AND (source_result IS NULL OR (jsonb_typeof(source_result)='object'
                AND source_result ? 'claim_token' AND source_result->'claim_token'='""'::jsonb)))
    );

CREATE FUNCTION mantis.revoke_scylla_recovery_tickets() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    IF TG_TABLE_NAME='agents' THEN
        UPDATE mantis.task_lease_recoveries SET source_revoked=true
        WHERE tenant_id=OLD.tenant_id AND source_agent_id=OLD.id AND NOT source_revoked;
    ELSE
        UPDATE mantis.task_lease_recoveries SET source_revoked=true
        WHERE tenant_id=OLD.tenant_id AND project_id=OLD.project_id AND source_agent_id=OLD.agent_id AND NOT source_revoked;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER revoke_scylla_recovery_grant AFTER UPDATE OF enabled ON mantis.project_grants
FOR EACH ROW WHEN (OLD.enabled AND NOT NEW.enabled) EXECUTE FUNCTION mantis.revoke_scylla_recovery_tickets();

CREATE TRIGGER revoke_scylla_recovery_agent AFTER UPDATE OF disabled_at ON mantis.agents
FOR EACH ROW WHEN (OLD.disabled_at IS NULL AND NEW.disabled_at IS NOT NULL)
EXECUTE FUNCTION mantis.revoke_scylla_recovery_tickets();
