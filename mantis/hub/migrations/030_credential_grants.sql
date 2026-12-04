CREATE TABLE credential_grants (
  credential_hash TEXT NOT NULL REFERENCES agents(token_hash) ON UPDATE CASCADE ON DELETE CASCADE,
  project TEXT NOT NULL REFERENCES projects(id),
  resource TEXT NOT NULL,
  resource_id TEXT NOT NULL,
  action TEXT NOT NULL,
  channel TEXT NOT NULL CHECK (channel IN ('mcp','rest')),
  enabled INTEGER NOT NULL CHECK (enabled IN (0,1)),
  version INTEGER NOT NULL CHECK (version > 0),
  PRIMARY KEY(credential_hash, project, resource, resource_id, action, channel)
);

CREATE INDEX credential_grants_discovery ON credential_grants(credential_hash,project,channel)
  WHERE enabled=1;
