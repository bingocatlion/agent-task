CREATE TABLE managed_console_sessions (
    agent_id TEXT PRIMARY KEY REFERENCES session_instances(agent_id) ON DELETE CASCADE,
    project TEXT NOT NULL REFERENCES projects(id),
    account_id INTEGER NOT NULL CHECK (account_id > 0),
    sponsor_agent_id TEXT NOT NULL REFERENCES agents(id),
    sponsor_token_hash TEXT NOT NULL,
    sponsor_grant_version INTEGER NOT NULL CHECK (sponsor_grant_version > 0),
    expires_at INTEGER NOT NULL,
    CHECK (agent_id <> sponsor_agent_id)
);
CREATE INDEX managed_console_account ON managed_console_sessions(project,account_id,agent_id);

CREATE TRIGGER managed_console_account_binding BEFORE INSERT ON managed_console_sessions
WHEN NOT EXISTS (
    SELECT 1 FROM session_instances i WHERE i.agent_id=NEW.agent_id
    AND i.project=NEW.project AND i.owner_user_id='portal:' || NEW.account_id
)
BEGIN
    SELECT RAISE(ABORT,'managed console account binding does not match the instance');
END;

DROP VIEW agent_credential_access;
CREATE VIEW agent_credential_access AS
    SELECT c.token_id,c.agent_id,c.token_hash,c.generation,
        CASE WHEN m.agent_id IS NULL THEN c.expires ELSE min(c.expires,m.expires_at,sponsor.expires) END AS expires,
        c.channel,c.permission_policy,a.name,g.project,g.scope,g.reviewer
    FROM agent_credentials c
    JOIN agents a ON a.id=c.agent_id
    JOIN agent_project_access g ON g.agent_id=a.id AND g.project=COALESCE(c.project,a.project)
    LEFT JOIN managed_console_sessions m ON m.agent_id=a.id
    LEFT JOIN agent_credentials sponsor ON sponsor.token_hash=m.sponsor_token_hash AND sponsor.agent_id=m.sponsor_agent_id
    LEFT JOIN agents sa ON sa.id=sponsor.agent_id
    WHERE a.revoked IS NULL AND c.revoked IS NULL AND g.enabled=1
      AND (m.agent_id IS NULL OR (
        g.project=m.project AND g.scope='write' AND g.reviewer=0
        AND sa.revoked IS NULL AND sponsor.revoked IS NULL
        AND sponsor.channel IN ('both','rest') AND sponsor.permission_policy=''
        AND COALESCE(sponsor.project,sa.project)=m.project
        AND (
            (sa.project=m.project AND sa.home_grant_enabled=1 AND sa.home_grant_version=m.sponsor_grant_version
             AND sa.scope IN ('write','admin') AND sa.reviewer=0)
            OR (sa.project<>m.project AND EXISTS (
                SELECT 1 FROM agent_project_grants sg WHERE sg.agent_id=sa.id AND sg.project=m.project
                AND sg.enabled=1 AND sg.version=m.sponsor_grant_version
                AND sg.scope IN ('write','admin') AND sg.reviewer=0
            ))
        )
      ));
