ALTER TABLE mantis.tasks ADD COLUMN description TEXT NOT NULL DEFAULT '';

CREATE TABLE mantis.runtime_owners (
  tenant_id TEXT PRIMARY KEY REFERENCES mantis.tenants(id),
  agent_id TEXT NOT NULL,
  token_id TEXT NOT NULL,
  FOREIGN KEY(tenant_id,agent_id) REFERENCES mantis.agents(tenant_id,id),
  FOREIGN KEY(tenant_id,token_id) REFERENCES mantis.agent_tokens(tenant_id,token_id)
);
