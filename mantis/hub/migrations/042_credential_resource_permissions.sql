ALTER TABLE agent_credentials ADD COLUMN permission_policy TEXT NOT NULL DEFAULT ''
    CHECK (permission_policy='' OR (independent=1 AND json_valid(permission_policy)
        AND json_type(permission_policy)='array' AND json_array_length(permission_policy) BETWEEN 1 AND 64));

DROP VIEW agent_credential_access;
CREATE VIEW agent_credential_access AS
    SELECT c.token_id,c.agent_id,c.token_hash,c.generation,c.expires,c.channel,c.permission_policy,a.name,g.project,g.scope,g.reviewer
    FROM agent_credentials c JOIN agents a ON a.id=c.agent_id
    JOIN agent_project_access g ON g.agent_id=a.id AND g.project=COALESCE(c.project,a.project)
    WHERE a.revoked IS NULL AND c.revoked IS NULL AND g.enabled=1;
