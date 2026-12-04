ALTER TABLE agents ADD COLUMN home_grant_version INTEGER NOT NULL DEFAULT 1 CHECK (home_grant_version > 0);
ALTER TABLE agent_credentials ADD COLUMN project TEXT REFERENCES projects(id);
ALTER TABLE dispatches ADD COLUMN credential_hash TEXT;

CREATE TABLE agent_project_grants (
    agent_id TEXT NOT NULL REFERENCES agents(id),
    project TEXT NOT NULL REFERENCES projects(id),
    scope TEXT NOT NULL CHECK (scope IN ('read','write','admin')),
    reviewer INTEGER NOT NULL CHECK (reviewer IN (0,1) AND (reviewer=0 OR scope='read')),
    enabled INTEGER NOT NULL CHECK (enabled IN (0,1)),
    version INTEGER NOT NULL CHECK (version > 0),
    PRIMARY KEY (agent_id,project)
);

CREATE INDEX agent_project_grants_project ON agent_project_grants(project,agent_id);

CREATE VIEW agent_project_access AS
    SELECT id AS agent_id,project,scope,reviewer,1 AS enabled,1 AS primary_grant,home_grant_version AS version FROM agents
    UNION ALL
    SELECT agent_id,project,scope,reviewer,enabled,0,version FROM agent_project_grants;

CREATE VIEW agent_credential_access AS
    SELECT c.token_id,c.agent_id,c.token_hash,c.generation,c.expires,c.channel,a.name,g.project,g.scope,g.reviewer
    FROM agent_credentials c JOIN agents a ON a.id=c.agent_id
    JOIN agent_project_access g ON g.agent_id=a.id AND g.project=COALESCE(c.project,a.project)
    WHERE a.revoked IS NULL AND c.revoked IS NULL AND g.enabled=1;
